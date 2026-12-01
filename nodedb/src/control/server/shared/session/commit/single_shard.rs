// SPDX-License-Identifier: BUSL-1.1

//! Single-shard COMMIT: resolve the transaction's staged post-images into one
//! redo record, then commit that record through the vShard's apply log. The
//! commit reads the resolve in parts and proposes them as they arrive (see
//! `resolve_parts`).
//!
//! The vShard has one apply log, its data-group log: the record is proposed
//! there and every replica, this node included, appends it to its own WAL and
//! installs it when the entry commits. COMMIT returns only once the record is
//! durable and installed here.
//!
//! The record carries the transaction's reads and snapshot ordinal. Every
//! replica's apply validates them against its own state before it installs,
//! so each replica reaches the same verdict at the record's log position.

use nodedb_physical::physical_task::PhysicalTask;

use crate::bridge::envelope::{ErrorCode, PhysicalPlan};
use crate::control::gateway::RouteDecision;
use crate::control::state::SharedState;
use crate::control::wal_replication::encode::chunk_room;
use crate::control::wal_replication::transaction_redo::{
    RedoTarget, TransactionRedoPayload, propose_transaction_redo,
};
use crate::wal::RedoPublish;

use super::super::connection::SessionId;
use super::super::outcome::{AbortReason, TxnDataPlane};
use super::super::read_set::ReadSetEntry;
use super::super::state::DpStagedMarker;
use super::super::store::SessionStore;
use super::resolve_parts::{ResolveParts, ResolveScope, propose_resolved};

/// One single-shard commit: the buffered batch, who commits it, and what its
/// apply validates.
pub(super) struct SingleShardCommit<'a> {
    pub sessions: &'a SessionStore,
    pub session_id: SessionId,
    pub buffered: &'a [PhysicalTask],
    pub dp_staged: &'a [DpStagedMarker],
    pub identity: &'a crate::control::security::identity::AuthenticatedIdentity,
    /// The vShard every write and every read of the batch is on.
    pub vshard_id: crate::types::VShardId,
    pub publishes: Vec<RedoPublish>,
    pub ts_preview: &'a super::ts_rejections::RejectedByCollection,
    /// The transaction's reads. The apply validates each one.
    pub reads: &'a [ReadSetEntry],
    /// The ordinal the apply validates `reads` and the written keys at.
    /// `None` for a transaction with no snapshot and no read.
    pub snapshot_ordinal: Option<i64>,
}

/// Single-shard commit: resolve the transaction's staged post-images into one
/// `RedoRecord` that also carries the commit's messages and the roles of its
/// identity, then commit it through the vShard's apply log with its reads and
/// snapshot. Returns `Some(reason)` on failure.
pub(super) async fn dispatch_single_shard(
    state: &SharedState,
    dp: &impl TxnDataPlane,
    commit: SingleShardCommit<'_>,
) -> Option<AbortReason> {
    let SingleShardCommit {
        sessions,
        session_id,
        buffered,
        dp_staged,
        identity,
        vshard_id,
        publishes,
        ts_preview,
        reads,
        snapshot_ordinal,
    } = commit;
    let tenant_id = identity.tenant_id;
    let plans: Vec<PhysicalPlan> = buffered.iter().map(|t| t.plan.clone()).collect();
    let database_id = buffered
        .first()
        .map(|task| task.database_id)
        .or_else(|| dp_staged.first().map(|marker| marker.database_id))
        .unwrap_or(crate::types::DatabaseId::DEFAULT);
    if buffered.iter().any(|task| task.database_id != database_id)
        || dp_staged
            .iter()
            .any(|marker| marker.database_id != database_id)
    {
        return Some(AbortReason::Dispatch(crate::Error::BadRequest {
            detail: "transaction spans multiple databases".to_owned(),
        }));
    }

    // `txn_id` is stamped on buffered tasks or held on the session for DP-staged writes.
    let Some(txn_id) = buffered
        .first()
        .and_then(|t| t.txn_id)
        .or_else(|| sessions.tx_id(session_id))
    else {
        return Some(AbortReason::Dispatch(crate::Error::Internal {
            detail: "single-shard commit: transaction carries no txn_id".into(),
        }));
    };

    // 1. Resolve the transaction's staged post-images on the owning core and
    //    read the first part. Read-only: reads `txn_overlays[txn_id]`, writes
    //    nothing. Every check of the resolve runs before it answers.
    let max_part_bytes = match chunk_room(state.redo_chunks.limits().max_entry_bytes) {
        Ok(room) => room as u64,
        Err(e) => return Some(AbortReason::Dispatch(e)),
    };
    let mut parts = ResolveParts::new(
        dp,
        ResolveScope {
            tenant_id,
            vshard_id,
            database_id,
            txn_id,
        },
        max_part_bytes,
    );
    // The header fields of the record. The resolve's parts carry its lists.
    let redo = crate::wal::RedoRecord {
        version: 1,
        ops: Vec::new(),
        calvin_stamp: None,
        cross_shard_applied: dp.applied_key(),
        row_sources: Vec::new(),
        publishes,
        row_changes: Vec::new(),
        // Every replica judges a role-guarded state transition against the
        // roles of the identity that commits.
        user_roles: identity.role_names(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    };

    // What the record's apply needs beside its resolved lists. The redo
    // sub-records carry the resolve-time bitemporal stamps. The apply's
    // funnel raises each one below the record's ordinal to that ordinal,
    // alike on every replica, so every replica installs each row on the same
    // version key.
    let mut payload = match TransactionRedoPayload::from_commit(
        state,
        database_id,
        tenant_id,
        redo,
        &plans,
        dp_staged,
        dp.event_source(),
    ) {
        Ok(payload) => payload,
        Err(e) => return Some(AbortReason::Dispatch(e)),
    };
    // Every read of a single-shard commit is homed on this vShard, so its
    // apply validates every one.
    payload.reads =
        crate::control::planner::calvin::tx_class::shared::versioned_read_entries(reads);
    payload.snapshot_ordinal = snapshot_ordinal;
    let has_publishes = !payload.redo.publishes.is_empty();
    // The resolve takes the buffered plans. The payload above holds what the
    // commit derives from them.
    let mut resolved = match parts.open(plans).await {
        Ok(resolved) => resolved,
        Err(reason) => return Some(reason),
    };

    // Re-verify local vShard leadership before anything durable happens. The
    // record resolves from this node's staging overlay, and a leadership
    // handoff can land during the resolve await above. The commit then
    // aborts side-effect-free and retryable: the retry sees the vShard is
    // non-local and routes through Calvin's replicated barrier.
    if !matches!(
        crate::control::gateway::live_leaders::resolve_live_decision(state, vshard_id.as_u32()),
        RouteDecision::Local
    ) {
        return Some(AbortReason::Serialization);
    }

    // A transaction with no durable write and no message installs nothing.
    if resolved.opened.op_count == 0 && !has_publishes {
        return None;
    }
    // The lines this authoritative resolve rejected, for the notice owed
    // once the record commits.
    let ts_committed = super::ts_rejections::resolved_rejected_by_collection(std::mem::take(
        &mut resolved.opened.ts_rejected,
    ));
    // 2. Commit the record through the vShard's apply log.
    let target = RedoTarget {
        tenant_id,
        database_id,
        vshard_id,
        system_ordinal: None,
    };
    let deadline = statement_deadline(state);
    let outcome = commit_redo(
        state,
        propose_resolved(state, target, payload, resolved, &mut parts, deadline),
    )
    .await;
    match outcome {
        Ok(applied) => {
            // The install's counts cover the resolve's and add the rows it
            // rejected at the record's log position.
            let committed = super::ts_rejections::with_applied(ts_committed, &applied);
            super::ts_rejections::raise_commit_rejections(ts_preview, &committed);
            None
        }
        Err(reason) => {
            if matches!(reason, AbortReason::Serialization) {
                super::super::hot_key::record_read_set_aborts(state, reads);
            }
            Some(reason)
        }
    }
}

/// Commit the messages of a transaction with no buffered write in a redo
/// record of their own, on the home vShard of the first message's topic.
/// Returns `Some(reason)` on failure, `None` when there is nothing to commit.
pub(super) async fn commit_publishes(
    state: &SharedState,
    tenant_id: crate::types::TenantId,
    publishes: Vec<RedoPublish>,
) -> Option<AbortReason> {
    let first = publishes.first()?;
    let database_id = crate::types::DatabaseId::new(first.database_id);
    let vshard_id = crate::types::VShardId::new(crate::event::topic::publish::topic_vshard(
        database_id,
        &first.topic,
    ));
    let redo = crate::wal::RedoRecord {
        version: 1,
        ops: Vec::new(),
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes,
        row_changes: Vec::new(),
        // A record of messages alone writes no row for a transition to judge.
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    };
    let payload = match TransactionRedoPayload::from_commit(
        state,
        database_id,
        tenant_id,
        redo,
        &[],
        &[],
        crate::event::EventSource::User,
    ) {
        Ok(payload) => payload,
        Err(e) => return Some(AbortReason::Dispatch(e)),
    };
    let target = RedoTarget {
        tenant_id,
        database_id,
        vshard_id,
        system_ordinal: None,
    };
    let deadline = statement_deadline(state);
    commit_redo(
        state,
        propose_transaction_redo(state, target, &payload, deadline),
    )
    .await
    .err()
}

/// The deadline every entry of a commit's redo proposal shares.
fn statement_deadline(state: &SharedState) -> tokio::time::Instant {
    crate::control::server::shared::session::StatementDeadline::of_statement(state).tokio_instant()
}

/// Run `propose`, the proposal of a commit's redo through its vShard's apply
/// log, which returns once the redo is durable and installed on this node.
/// Returns the lines and rows the install's timeseries batches rejected, by
/// collection.
///
/// A fail point ahead of the real commit lets a test force this exact
/// synchronous-failure branch (an `AbortReason` back to `run_commit`,
/// which compensates a finalized DDL) without touching disk.
async fn commit_redo(
    state: &SharedState,
    propose: impl std::future::Future<
        Output = crate::Result<crate::control::wal_replication::AppliedOutput>,
    >,
) -> Result<super::ts_rejections::RejectedByCollection, AbortReason> {
    if let Err(e) = inject_commit_failure(state.node_id) {
        return Err(AbortReason::Dispatch(e));
    }
    // The proposal forwards to the group leader and returns once the redo is
    // committed and applied on this node by the apply loop. A redo past the
    // entry limit travels as chunks, then its final entry.
    match propose.await {
        Ok(applied) => Ok(super::ts_rejections::applied_rejected_by_collection(
            &applied,
        )),
        // A read or a written key moved past the snapshot: the apply refused
        // the record on every replica.
        Err(crate::Error::DataPlane(code)) if is_serialization_refusal(&code) => {
            Err(AbortReason::Serialization)
        }
        Err(crate::Error::CalvinSerializationConflict) => Err(AbortReason::Serialization),
        Err(crate::Error::DataPlane(code)) => Err(AbortReason::BatchRejected { code: Some(code) }),
        Err(e) => {
            tracing::warn!(error = %e, "transaction redo commit failed");
            Err(AbortReason::Dispatch(e))
        }
    }
}

/// Whether the apply refused a redo record because a committed version of a
/// read or a written key has an ordinal above the transaction's snapshot.
fn is_serialization_refusal(code: &ErrorCode) -> bool {
    matches!(code, ErrorCode::ConflictRetry)
}

/// The `commit::single_shard_redo_commit` fail point of node `node_id`.
/// Compiles to `Ok(())` outside the `failpoints` feature.
fn inject_commit_failure(node_id: u64) -> crate::Result<()> {
    crate::fail_point_err!(
        crate::fail_point::FailScope::Node(node_id),
        "commit::single_shard_redo_commit",
        |detail| crate::Error::Internal { detail }
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;

    use nodedb_cluster::calvin::types::IncarnationKind;
    use nodedb_types::id::VShardId;
    use nodedb_types::{DatabaseId, QualifiedCollection, TenantId};

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::bridge::envelope::Response;
    use crate::control::security::identity::{AuthenticatedIdentity, DatabaseSet, Role};
    use crate::control::server::shared::session::commit::ts_rejections::RejectedByCollection;
    use crate::wal::WalManager;

    struct DummyDp;

    impl TxnDataPlane for DummyDp {
        fn dispatch_no_wal<'a>(
            &'a self,
            _task: PhysicalTask,
        ) -> Pin<Box<dyn Future<Output = crate::Result<Response>> + Send + 'a>> {
            Box::pin(async {
                Err(crate::Error::Internal {
                    detail: "dummy dp".into(),
                })
            })
        }

        fn event_source(&self) -> crate::event::EventSource {
            crate::event::EventSource::User
        }
    }

    fn identity() -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_internal_service(
            0,
            "_single_shard_test",
            TenantId::new(1),
            vec![Role::Superuser],
            true,
            None,
            DatabaseSet::All,
        )
    }

    #[tokio::test]
    async fn single_shard_checks_database_match_and_derives_txn_id_from_session() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("single-shard.wal")).expect("wal"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("state");
        let sessions = SessionStore::new();
        let addr: std::net::SocketAddr = "127.0.0.1:5350".parse().expect("addr");
        sessions.ensure_session(addr);
        sessions.begin(addr).expect("begin");
        let id = SessionId::from(&addr);
        let ts_preview = RejectedByCollection::default();

        // Cross-database DP-staged markers refuse cleanly before resolve.
        let mixed = vec![
            DpStagedMarker {
                vshard_id: VShardId::new(2),
                database_id: DatabaseId::DEFAULT,
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "orders"),
                incarnation_kind: IncarnationKind::Collection,
                sum_targets: Vec::new(),
                adds_storage: false,
                lease_scope: None,
            },
            DpStagedMarker {
                vshard_id: VShardId::new(2),
                database_id: DatabaseId::new(7),
                collection: QualifiedCollection::new(DatabaseId::new(7), "items"),
                incarnation_kind: IncarnationKind::Collection,
                sum_targets: Vec::new(),
                adds_storage: false,
                lease_scope: None,
            },
        ];
        let err = dispatch_single_shard(
            &state,
            &DummyDp,
            SingleShardCommit {
                sessions: &sessions,
                session_id: id,
                buffered: &[],
                dp_staged: &mixed,
                identity: &identity(),
                vshard_id: VShardId::new(2),
                publishes: Vec::new(),
                ts_preview: &ts_preview,
                reads: &[],
                snapshot_ordinal: None,
            },
        )
        .await;
        assert!(matches!(
            err,
            Some(AbortReason::Dispatch(crate::Error::BadRequest { .. }))
        ));

        // Same-database DP-staged marker passes txn_id lookup and enters `from_commit`
        // (surfacing CollectionNotFound on missing sum target instead of missing txn_id).
        let with_missing_target = vec![DpStagedMarker {
            vshard_id: VShardId::new(2),
            database_id: DatabaseId::DEFAULT,
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "orders"),
            incarnation_kind: IncarnationKind::Collection,
            sum_targets: vec!["absent_sum".into()],
            adds_storage: false,
            lease_scope: None,
        }];
        let err = dispatch_single_shard(
            &state,
            &DummyDp,
            SingleShardCommit {
                sessions: &sessions,
                session_id: id,
                buffered: &[],
                dp_staged: &with_missing_target,
                identity: &identity(),
                vshard_id: VShardId::new(2),
                publishes: Vec::new(),
                ts_preview: &ts_preview,
                reads: &[],
                snapshot_ordinal: None,
            },
        )
        .await;
        assert!(matches!(
            err,
            Some(AbortReason::Dispatch(crate::Error::CollectionNotFound { collection, .. }))
                if collection == "absent_sum"
        ));
    }
}
