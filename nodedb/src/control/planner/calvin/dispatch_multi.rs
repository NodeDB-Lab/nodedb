// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral strict atomic Calvin task-set dispatch (static path).
//!
//! The universal strict entry point validates the complete task set, rejects
//! mid-block statements, builds one static `TxClass`, and routes exactly one
//! submit-and-await to the sequencer group leader.
//!
//! It takes the session-derived inputs the core needs — the dispatch's position
//! in the transaction lifecycle and the session read-set — as plain parameters,
//! so both the pgwire and native protocol paths can supply them and share one
//! implementation. The optional Data-Plane response is present only when the
//! scheduler retained a materialized applied primary response; it is absent
//! when no response was retained.
//!
//! The OLLP (dependent-predicate) variant is intentionally NOT handled here: it
//! is still tied to the local `OllpOrchestrator` and completion registry and is
//! not yet leader-routed. Callers that can carry a dependent predicate must
//! route that case through their own OLLP path.

use crate::bridge::envelope::Response;
use crate::control::planner::calvin::single_vshard_route::single_vshard_commits_through_calvin;
use crate::control::planner::calvin::{
    CrossShardTxnMode, DispatchClass, TxnDispatchPosition, build_single_vshard_tx_class,
    classify_dispatch, read_vshards_of, submit_calvin_routed,
};
use crate::control::planner::period_lock::{
    JudgedReads, has_cross_shard_period_lock, judge_period_references,
};
use crate::control::server::shared::authorization::AuthorizedTaskSet;
use crate::control::server::shared::check_constraint::refuse_unjudged_write;
use crate::control::server::shared::session::read_set::{ReadSetEntry, read_snapshot_ordinal};
use crate::control::state::SharedState;
use crate::event::EventSource;
use crate::types::TenantId;
use nodedb_physical::physical_task::PhysicalTask;

/// What a Calvin transaction's participants validate as they apply: its
/// reads, and the snapshot ordinal they validate the reads and the written
/// keys at.
#[derive(Debug, Clone, Copy)]
pub(crate) struct TxnReads<'a> {
    pub entries: &'a [ReadSetEntry],
    /// `None` for a transaction with no snapshot and no read.
    pub snapshot_ordinal: Option<i64>,
}

impl<'a> TxnReads<'a> {
    /// A transaction that read nothing and holds no snapshot.
    pub(crate) fn none() -> Self {
        Self {
            entries: &[],
            snapshot_ordinal: None,
        }
    }

    /// The reads of a statement outside a transaction block. Only a read
    /// that pinned its own cut can join one, so the snapshot is the lowest
    /// such cut.
    pub(crate) fn autocommit(entries: &'a [ReadSetEntry]) -> crate::Result<Self> {
        Ok(Self {
            entries,
            snapshot_ordinal: read_snapshot_ordinal(None, entries)?,
        })
    }
}

/// The sources a Calvin transaction's writes commit under.
#[derive(Debug, Clone)]
pub(crate) struct TxnProvenance {
    /// The transaction's own source.
    pub event_source: EventSource,
    /// Indexes into the task set of the tasks a trigger body buffered. Their
    /// rows commit under `Trigger`.
    pub body_tasks: Vec<u32>,
    /// The messages the transaction's trigger bodies published, as
    /// [`crate::wal::RedoPublish::encode_all`] wrote them. Empty for none.
    pub publishes: Vec<u8>,
    /// The encoded dedup key of the cross-shard request the transaction
    /// applies, with the vShard the request addresses. `None` for any other
    /// transaction.
    pub applied_key: Option<(Vec<u8>, u32)>,
    /// The roles of the identity whose writes the transaction commits. Every
    /// replica judges a role-guarded state transition against them.
    pub user_roles: Vec<String>,
}

impl TxnProvenance {
    /// A client transaction no trigger body joined, written by an identity
    /// holding `user_roles`.
    pub(crate) fn client(user_roles: Vec<String>) -> Self {
        Self {
            event_source: EventSource::User,
            body_tasks: Vec::new(),
            publishes: Vec::new(),
            applied_key: None,
            user_roles,
        }
    }
}

/// Submit one trusted internal strict atomic static Calvin task set.
///
/// The task set must be non-empty. Both single- and multi-participant task sets
/// are admitted only at autocommit or commit flush; a mid-block statement is
/// rejected because it cannot be atomically buffered. The permissive
/// single-vShard builder is used for every task set: it accepts one or more
/// write participants while deriving all write homes internally, including both
/// endpoints of graph edges. The full read set remains part of the transaction
/// class, retaining read participants and their OCC observations.
///
/// On success, `Some(Response)` means the scheduler retained a materialized
/// applied primary response; `None` means no response was retained. This is not
/// an affected-row envelope and callers must apply their own operation semantics.
///
/// Every participant stamps `provenance` on the transaction's writes, and
/// validates the `reads` homed on it at their snapshot ordinal. The reads
/// also hold the reference row of each period-locked write (see
/// [`judge_period_references`]).
pub(crate) async fn dispatch_strict_atomic_tasks_to_calvin(
    state: &SharedState,
    tasks: &[PhysicalTask],
    tenant_id: TenantId,
    position: TxnDispatchPosition,
    reads: TxnReads<'_>,
    lock_owner: Option<nodedb_cluster::calvin::types::TxnIdWire>,
    provenance: TxnProvenance,
) -> crate::Result<Option<Response>> {
    // The Data Plane takes a sequenced write as one its stage judged. A COMMIT
    // flush holds staged writes only.
    let resolved = if position == TxnDispatchPosition::CommitFlush {
        crate::control::write_resolve::resolve_staged_tasks_for_log(state, tasks).await?
    } else {
        for task in tasks {
            refuse_unjudged_write(state, task, "an autocommit write across shards")?;
        }
        crate::control::write_resolve::resolve_tasks_for_log(state, tasks).await?
    };
    let tasks = resolved.as_deref().unwrap_or(tasks);
    let judged = judge_period_references(state, tasks, reads).await?;
    let reads = judged.as_ref().map_or(reads, JudgedReads::txn_reads);
    let mut tx_class = admit_strict_atomic_tasks(tasks, tenant_id, position, reads.entries)?;
    tx_class.snapshot_ordinal = reads.snapshot_ordinal;
    tx_class.set_lock_owner(lock_owner);
    tx_class.set_event_source(provenance.event_source.wal_code());
    tx_class.set_body_plans(provenance.body_tasks);
    tx_class.set_publishes(provenance.publishes);
    tx_class.set_user_roles(provenance.user_roles);
    // A COMMIT returns no rows: its statements answered when they ran.
    if position == TxnDispatchPosition::CommitFlush {
        tx_class.set_answer_counts_only();
    }
    if let Some((applied_key, vshard)) = provenance.applied_key {
        tx_class.set_applied_key(applied_key, vshard);
    }
    submit_calvin_routed(state, tx_class).await
}

/// Validate strict atomic admission and build its one static transaction class.
/// Kept pure so the empty/mid-block gates and complete-home construction are
/// testable.
fn admit_strict_atomic_tasks(
    tasks: &[PhysicalTask],
    tenant_id: TenantId,
    position: TxnDispatchPosition,
    reads: &[ReadSetEntry],
) -> crate::Result<nodedb_cluster::calvin::types::TxClass> {
    if tasks.is_empty() {
        return Err(crate::Error::BadRequest {
            detail: "strict atomic Calvin task set cannot be empty".to_owned(),
        });
    }
    if position == TxnDispatchPosition::MidBlockStatement {
        return Err(crate::Error::CrossShardInExplicitTransaction);
    }
    // This constructor permits one or more write participants and derives the
    // complete write-home set itself. In particular, graph edges contribute both
    // endpoint homes, which the task-level classifier cannot reconstruct from a
    // task's routed source home alone. It still unions `reads` into participants
    // and carries them for each participant's apply to validate.
    build_single_vshard_tx_class(tasks, tenant_id, reads)
}

/// Preserve the legacy multi-shard helper's admission ordering independent of
/// the async sequencer state: cross-shard mid-block statements are rejected
/// before the mode branch, including best-effort mode.
fn admit_legacy_multi_shard_dispatch(
    cross_shard_mode: CrossShardTxnMode,
    position: TxnDispatchPosition,
) -> crate::Result<()> {
    if position == TxnDispatchPosition::MidBlockStatement {
        return Err(crate::Error::CrossShardInExplicitTransaction);
    }
    match cross_shard_mode {
        CrossShardTxnMode::Strict => Ok(()),
        CrossShardTxnMode::BestEffortNonAtomic => Err(crate::Error::Internal {
            detail: "unexpected non-Calvin dispatch outcome for strict multi-shard query"
                .to_owned(),
        }),
    }
}

/// Drive the authorized strict Calvin multi-shard path.
///
/// This API serves multi-shard dispatch, and a one-vShard autocommit set that
/// holds settlement reads or carries a `RETURNING` contract. Its strict
/// branch delegates to
/// [`dispatch_strict_atomic_tasks_to_calvin`], while multi-shard best-effort
/// remains rejected because this helper has no non-atomic dispatch
/// implementation.
/// The transaction carries the roles of the identity the tasks were
/// authorized for. `reads` are a statement's plan-derivation reads, each at
/// the cut it pinned.
pub async fn dispatch_authorized_tasks_to_calvin(
    state: &SharedState,
    authorized: AuthorizedTaskSet,
    tenant_id: TenantId,
    cross_shard_mode: CrossShardTxnMode,
    position: TxnDispatchPosition,
    reads: &[ReadSetEntry],
    lock_owner: Option<nodedb_cluster::calvin::types::TxnIdWire>,
) -> crate::Result<Option<Response>> {
    let authorized = authorized.into_tasks();
    let user_roles = authorized
        .first()
        .map(|task| task.identity().role_names())
        .unwrap_or_default();
    let tasks: Vec<PhysicalTask> = authorized
        .into_iter()
        .map(|task| task.into_physical_task())
        .collect();
    let read_vshards = read_vshards_of(reads)?;
    match classify_dispatch(&tasks, &read_vshards) {
        DispatchClass::MultiShard { .. } => {
            admit_legacy_multi_shard_dispatch(cross_shard_mode, position)?;
            dispatch_strict_atomic_tasks_to_calvin(
                state,
                &tasks,
                tenant_id,
                position,
                TxnReads::autocommit(reads)?,
                lock_owner,
                TxnProvenance::client(user_roles),
            )
            .await
        }
        DispatchClass::SingleShard { .. }
            if single_vshard_commits_through_calvin(&tasks, reads, position)
                || (position == TxnDispatchPosition::Autocommit
                    && has_cross_shard_period_lock(state, &tasks)?) =>
        {
            dispatch_strict_atomic_tasks_to_calvin(
                state,
                &tasks,
                tenant_id,
                position,
                TxnReads::autocommit(reads)?,
                lock_owner,
                TxnProvenance::client(user_roles),
            )
            .await
        }
        DispatchClass::SingleShard { .. } => Err(crate::Error::Internal {
            detail: "unexpected single-shard classification on the strict multi-shard Calvin path"
                .to_owned(),
        }),
    }
}

#[cfg(test)]
#[path = "dispatch_multi_tests.rs"]
mod tests;
