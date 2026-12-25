// SPDX-License-Identifier: BUSL-1.1

//! The neutral COMMIT sequence: classify the transaction's dispatch, replay its
//! durable batch, then run every post-commit side effect (`post_commit`).

use crate::control::planner::calvin::read_vshards_of;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;

use super::super::commit_fence;
use super::super::connection::SessionId;
use super::super::outcome::{AbortReason, CommitOutcome, TxnDataPlane};
use super::super::read_set::read_snapshot_ordinal;
use super::super::reservation_release;
use super::super::state::TransactionState;
use super::super::store::SessionStore;
use super::buffered_dispatch::BufferedCommit;
use super::ddl_steps::{begin_ddl, compensate_finalized_ddl};
use super::metering::resolve_buffered_write_scopes;
use super::post_commit::{CommittedTxn, finish_committed};
use super::single_shard::commit_publishes;

/// Run the neutral COMMIT sequence for one collision-free session.
///
/// Returns [`CommitOutcome::Committed`] once every durable batch has flushed
/// and all post-commit side effects have fired, or [`CommitOutcome::Aborted`]
/// with the reason the transport maps to its wire error. COMMIT of an
/// aborted block runs the ROLLBACK sequence and returns
/// [`CommitOutcome::RolledBack`], as PostgreSQL does.
pub async fn run_commit(
    sessions: &SessionStore,
    session_id: SessionId,
    identity: &AuthenticatedIdentity,
    state: &SharedState,
    dp: &impl TxnDataPlane,
) -> CommitOutcome {
    if sessions.transaction_state(session_id) == TransactionState::Failed {
        return match super::super::lifecycle::run_rollback(
            sessions, session_id, identity, state, dp,
        )
        .await
        {
            Ok(()) => CommitOutcome::RolledBack,
            Err(e) => CommitOutcome::Aborted {
                reason: AbortReason::Dispatch(e),
            },
        };
    }
    // A cross-shard read made earlier in the same request as this COMMIT is
    // still pending in the connection scope. It joins the read-set first.
    super::super::pending_shard_reads::record_pending(sessions, session_id);
    let read_set = sessions.take_read_set(session_id);
    // The engine side effects this transaction's index DDL deferred. They run
    // once its catalog entries landed, below. An abort before then drops them
    // with the buffer.
    let deferred_effects = super::super::ddl_buffer::drain_effects();
    // Peek the buffered write tasks WITHOUT draining them or leaving the block.
    // The session stays `InBlock` through classification and dispatch; the
    // buffered batch is flushed to Calvin as the COMMIT finalization (see
    // `run_commit_calvin`), then `sessions.commit` below drains the buffer.
    let buffered = sessions.buffered_tasks(session_id);
    let dp_staged = sessions.dp_staged_markers(session_id);
    // The lines the statements reported rejected, to compare with COMMIT's.
    let ts_preview = super::ts_rejections::preview_by_collection(
        &buffered,
        &sessions.ts_preview_rejected(session_id),
    );
    // The messages the transaction's trigger bodies published. They commit in
    // its redo record, and the Event Plane delivers them from there.
    let publishes = sessions.take_pending_publishes(session_id);
    let tenant_id = identity.tenant_id;
    // The read-set widens dispatch classification: a transaction that writes
    // vShard X and read vShard Y participates in {X, Y} and routes through
    // Calvin with Y as a participant. A homed cross-shard read enlists its
    // home the same way, on a single node too. Each participant's apply
    // validates the reads homed on it.
    let read_vshards = match read_vshards_of(&read_set) {
        Ok(vshards) => vshards,
        Err(error) => {
            reservation_release::release_and_rollback(state, sessions, session_id, identity, dp)
                .await;
            return CommitOutcome::Aborted {
                reason: AbortReason::Dispatch(error),
            };
        }
    };

    // The metering scopes for the non-stageable writes are resolved before
    // anything durable is written: a scope error aborts the COMMIT here,
    // where nothing needs undoing.
    let metering_scopes = match resolve_buffered_write_scopes(state, identity, &buffered) {
        Ok(scopes) => scopes,
        Err(error) => {
            reservation_release::release_and_rollback(state, sessions, session_id, identity, dp)
                .await;
            return CommitOutcome::Aborted {
                reason: AbortReason::Dispatch(error),
            };
        }
    };

    // Re-check every deferred UNIQUE secondary index build before finalizing
    // any DDL or dispatching any buffered DML. A duplicate inserted between
    // statement time and COMMIT aborts cleanly here with full rollback so
    // sibling writes never become durable.
    if let Err(error) =
        validate_deferred_unique_indexes(state, sessions, session_id, &deferred_effects).await
    {
        reservation_release::release_and_rollback(state, sessions, session_id, identity, dp).await;
        return CommitOutcome::Aborted {
            reason: AbortReason::DdlPropose(error),
        };
    }

    // In-transaction `MERGE`, `UPDATE ... FROM <source>`, and `INSERT ... SELECT`
    // are resolved + staged into concrete, surrogate-carrying point writes
    // (`PointInsert` / `PointPut` / `PointDelete`) at STATEMENT time
    // (`session::expander_stage`), so by COMMIT the buffer already holds those
    // concrete point ops — no raw `Merge` / `UpdateFromJoin` / `InsertSelect`
    // plan remains to expand here, and COMMIT invokes no expander at all.

    // Buffered transactional DDL is finalized to the catalog before any
    // buffered DML dispatches — see `ddl_flush`'s module doc for why finalize
    // must precede dispatch. The reserved objects are handled inline in each
    // branch below, not hoisted here: only the buffered-DML branch dispatches
    // anything afterward that can fail in a way compensation will undo.
    if buffered.is_empty() && dp_staged.is_empty() {
        // Read-only interactive transaction: every read ran at the block's one
        // snapshot, so the reads are consistent with each other and the
        // transaction commits without validation.
        // No buffered DML for this DDL to race, so finalize it here,
        // symmetrically with the buffered branch below.
        let ddl_compensation =
            match begin_ddl_or_rollback(state, sessions, session_id, identity, dp).await {
                Ok(result) => result,
                Err(reason) => return CommitOutcome::Aborted { reason },
            };
        // A transaction whose bodies published with no buffered write (an
        // INSTEAD OF body that replaced every write) commits its messages in
        // a redo record of their own. Nothing else dispatches in this path:
        // the remaining steps (metering, session drain, offset/GAP_FREE
        // finalize, field-inference merge) report no dispatch failure for a
        // finalize to compensate.
        if let Some(reason) = commit_publishes(state, tenant_id, publishes).await {
            compensate_finalized_ddl(state, &ddl_compensation).await;
            reservation_release::release_and_rollback(state, sessions, session_id, identity, dp)
                .await;
            return CommitOutcome::Aborted { reason };
        }
    } else {
        // Every buffered write was planned at STATEMENT time and is dispatched
        // only now, so the catalog has had the whole open block to move on.
        // Re-compare the descriptor versions the statements were planned
        // against before anything durable is written — an abort here leaves no
        // side effect and the client retries the transaction.
        if let Some(reason) = commit_fence::check_buffered_descriptors(
            state.credentials.catalog(),
            sessions,
            session_id,
        ) {
            reservation_release::release_and_rollback(state, sessions, session_id, identity, dp)
                .await;
            return CommitOutcome::Aborted { reason };
        }
        // Reserve and finalize the buffered DDL BEFORE dispatching any
        // buffered DML: a crash after this point leaves a real, cataloged,
        // empty, droppable collection rather than rows durable in a
        // collection with no catalog row anywhere.
        // The snapshot the apply validates the reads and the written keys at.
        let snapshot_ordinal = match read_snapshot_ordinal(
            sessions.tx_snapshot(session_id).map(|cut| cut.ordinal),
            &read_set,
        ) {
            Ok(snapshot) => snapshot,
            Err(error) => {
                reservation_release::release_and_rollback(
                    state, sessions, session_id, identity, dp,
                )
                .await;
                return CommitOutcome::Aborted {
                    reason: AbortReason::Dispatch(error),
                };
            }
        };
        let ddl_compensation =
            match begin_ddl_or_rollback(state, sessions, session_id, identity, dp).await {
                Ok(result) => result,
                Err(reason) => return CommitOutcome::Aborted { reason },
            };
        let dispatch = BufferedCommit {
            sessions,
            session_id,
            identity,
            state,
            dp,
            buffered: &buffered,
            dp_staged: &dp_staged,
            read_set: &read_set,
            snapshot_ordinal,
            ts_preview: &ts_preview,
        };
        if let Some(outcome) = dispatch
            .dispatch(&read_vshards, publishes, &ddl_compensation)
            .await
        {
            return outcome;
        }
    }

    // Every abort branch above has already returned, so every buffered write
    // durably committed.
    finish_committed(CommittedTxn {
        sessions,
        session_id,
        identity,
        state,
        dp,
        buffered: &buffered,
        dp_staged: &dp_staged,
        metering_scopes: &metering_scopes,
        deferred_effects,
    })
    .await
}

/// Validate every deferred UNIQUE secondary index build before any catalog
/// entry finalizes or buffered DML dispatches. Runs without holding the local
/// DDL preparation lock so an unbounded table scan does not block unrelated
/// node DDL; the Data Plane `BackfillIndex` step remains the authoritative
/// final uniqueness gate if a concurrent write races between this pre-check
/// and backfill.
async fn validate_deferred_unique_indexes(
    state: &SharedState,
    sessions: &SessionStore,
    session_id: SessionId,
    deferred_effects: &[super::super::ddl_effect::DeferredDdlEffect],
) -> crate::Result<()> {
    let unique_builds: Vec<_> = deferred_effects
        .iter()
        .filter_map(|effect| match effect {
            super::super::ddl_effect::DeferredDdlEffect::SecondaryIndexBuild(build)
                if build.unique =>
            {
                Some(build)
            }
            _ => None,
        })
        .collect();
    if unique_builds.is_empty() {
        return Ok(());
    }
    let txn_id = sessions.tx_id(session_id);
    for build in unique_builds {
        crate::control::server::shared::ddl::neutral::collection::index::build::validate_unique_index_candidates(
            state, build, txn_id,
        )
        .await
        .map_err(crate::Error::from)?;
    }
    Ok(())
}

/// Finalize buffered DDL and, on error, run full abort rollback cleanup plus
/// Data-Plane DDL restoration (because `begin_ddl` consumes `ddl_buffer` before
/// proposing).
async fn begin_ddl_or_rollback(
    state: &SharedState,
    sessions: &SessionStore,
    session_id: SessionId,
    identity: &AuthenticatedIdentity,
    dp: &impl TxnDataPlane,
) -> Result<Option<Vec<nodedb_cluster::PendingDdlObject>>, AbortReason> {
    let ddl_snapshot = super::super::ddl_buffer::with_buffered(|buf| buf.to_vec());
    match begin_ddl(state, sessions, session_id).await {
        Ok(result) => Ok(result),
        Err(error) => {
            reservation_release::release_and_rollback(state, sessions, session_id, identity, dp)
                .await;
            if let Some(snapshot) = ddl_snapshot.filter(|s| !s.is_empty())
                && !super::super::ddl_buffer::is_active()
                && let Err(restore_err) =
                    super::super::ddl_rollback::restore_data_plane(state, &snapshot).await
            {
                tracing::warn!(
                    error = %restore_err,
                    "failed to restore Data Plane DDL after COMMIT DDL failure"
                );
            }
            Err(AbortReason::DdlPropose(error))
        }
    }
}

#[cfg(test)]
#[path = "run_tests.rs"]
mod tests;
