// SPDX-License-Identifier: BUSL-1.1

//! Fold a committed `CalvinReadResult`, `CalvinSequenceEffects` or
//! `CalvinReadTimeout` entry into the barrier log of its txn on its target
//! vShard.
//!
//! The event lands in the txn's stored row first (see
//! [`crate::control::cluster::calvin::scheduler::barrier_store`]), then in
//! the vShard's read-result buffer, which wakes the scheduler. An event that
//! applies before this node granted the txn, or before a scheduler for the
//! vShard runs here, waits in the buffer or its row: none is dropped. An
//! event for a position the vShard's applied ledger holds is dropped: the
//! txn finished, and no barrier of it opens again.
//!
//! The entry counts as durably applied once its row holds the event. Boot
//! resumes Raft delivery above the group's durable applied floor, so the
//! row is what a barrier reads after a restart. The row is visible at once
//! and durable before the floor that covers it: the settle pass persists
//! every saved row before it saves a floor. A row write that fails leaves
//! the event in memory alone, and the entry breaks the applied prefix: a
//! restart delivers it again.

use crate::control::array_sync::raft_apply::AppliedPosition;
use crate::control::cluster::calvin::BarrierEvent;
use crate::control::cluster::calvin::scheduler::barrier_store;
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;
use crate::control::distributed_applier::propose_tracker::AppliedWrite;
use crate::control::wal_replication::types::PlanSequenceEffects;

use super::context::ApplyContext;
use super::proposal_gate::EntryOutcome;

/// Fields extracted from a `ReplicatedWrite::CalvinReadResult` entry.
pub(super) struct CalvinReadResultFields<'a> {
    pub target_vshard: u32,
    pub epoch: u64,
    pub position: u32,
    pub passive_vshard: u32,
    pub values: &'a [u8],
    /// The passive read failed: the entry carries no values.
    pub refused: bool,
}

/// Decode `fields.values` and fold the read result, or the refusal of a
/// failed read, into the barrier log of its txn on `fields.target_vshard`,
/// then complete the propose waiter.
pub(super) fn forward_calvin_read_result(
    ctx: ApplyContext<'_>,
    pos: AppliedPosition,
    fields: CalvinReadResultFields<'_>,
) -> EntryOutcome {
    if fields.refused {
        return fold_barrier_event(
            ctx,
            pos,
            fields.target_vshard,
            TxnId::new(fields.epoch, fields.position),
            BarrierEvent::ReadRefused {
                passive_vshard: fields.passive_vshard,
            },
        );
    }
    let values: Vec<(
        nodedb_physical::physical_plan::meta::PassiveReadKeyId,
        nodedb_types::Value,
    )> = match zerompk::from_msgpack(fields.values) {
        Ok(decoded) => decoded,
        Err(e) => {
            // Every replica decodes the same bytes and refuses them alike,
            // so each barrier of the txn lacks this result and waits for
            // the log's timeout entry. A restart refuses them again, so the
            // refusal holds nothing to keep.
            tracing::warn!(
                group_id = pos.group_id,
                index = pos.log_index,
                error = %e,
                "failed to decode CalvinReadResult payload"
            );
            ctx.tracker.complete(
                pos.group_id,
                pos.log_index,
                pos.applied_key,
                Err(crate::Error::Serialization {
                    format: "msgpack".into(),
                    detail: format!("CalvinReadResult payload: {e}"),
                }),
            );
            return EntryOutcome::Applied {
                durable: true,
                result: None,
            };
        }
    };
    fold_barrier_event(
        ctx,
        pos,
        fields.target_vshard,
        TxnId::new(fields.epoch, fields.position),
        BarrierEvent::Read {
            passive_vshard: fields.passive_vshard,
            values,
        },
    )
}

/// Fold a `CalvinSequenceEffects` entry of txn `(epoch, position)`, the
/// changes `plans` of `source_vshard`, into its barrier log on
/// `target_vshard`, then complete the propose waiter. The event's stored row
/// is its durable effect, as for a read result.
pub(super) fn forward_calvin_sequence_effects(
    ctx: ApplyContext<'_>,
    pos: AppliedPosition,
    target_vshard: u32,
    (epoch, position): (u64, u32),
    source_vshard: u32,
    plans: &[PlanSequenceEffects],
) -> EntryOutcome {
    fold_barrier_event(
        ctx,
        pos,
        target_vshard,
        TxnId::new(epoch, position),
        BarrierEvent::Sequences {
            source_vshard,
            plans: plans.to_vec(),
        },
    )
}

/// Fold a `CalvinReadTimeout` entry for txn `(epoch, position)` into its
/// barrier log on `target_vshard`, then complete the propose waiter.
pub(super) fn forward_calvin_read_timeout(
    ctx: ApplyContext<'_>,
    pos: AppliedPosition,
    target_vshard: u32,
    epoch: u64,
    position: u32,
) -> EntryOutcome {
    fold_barrier_event(
        ctx,
        pos,
        target_vshard,
        TxnId::new(epoch, position),
        BarrierEvent::Timeout,
    )
}

/// Fold `event` for `txn` into its stored row and `target_vshard`'s buffer,
/// unless the txn finished on this replica, and complete the entry's
/// propose waiter.
fn fold_barrier_event(
    ctx: ApplyContext<'_>,
    pos: AppliedPosition,
    target_vshard: u32,
    txn: TxnId,
    event: BarrierEvent,
) -> EntryOutcome {
    if matches!(
        event,
        BarrierEvent::Read { .. } | BarrierEvent::ReadRefused { .. }
    ) {
        ctx.state
            .calvin
            .read_results
            .vshard(target_vshard)
            .note_read_applied(pos.group_id, pos.log_index);
    }
    let saved = fold_unless_finished(ctx, target_vshard, txn, event);
    tracing::debug!(
        node_id = ctx.state.node_id,
        group_id = pos.group_id,
        index = pos.log_index,
        vshard_id = target_vshard,
        epoch = txn.epoch,
        position = txn.position,
        saved,
        "calvin: barrier entry applied"
    );
    // The event reached this replica's barrier either way: the waiter
    // learns the entry committed.
    ctx.tracker.complete(
        pos.group_id,
        pos.log_index,
        pos.applied_key,
        Ok(AppliedWrite::new(Vec::new())),
    );
    EntryOutcome::Applied {
        durable: saved,
        result: None,
    }
}

/// Fold `event` of `txn` into its stored row and `vshard_id`'s buffer,
/// unless the txn finished on this replica. Returns whether the row holds
/// the event, or needs none.
fn fold_unless_finished(
    ctx: ApplyContext<'_>,
    vshard_id: u32,
    txn: TxnId,
    event: BarrierEvent,
) -> bool {
    if is_finished(ctx, vshard_id, txn) {
        return true;
    }
    let saved = save_and_buffer(ctx, vshard_id, txn, event);
    // The scheduler marks the ledger before it drops a finished txn's
    // entries. A finish between the check above and the save saw no entry
    // to drop, so this drops the one just saved.
    if is_finished(ctx, vshard_id, txn) {
        drop_finished(ctx, vshard_id, txn);
    }
    saved
}

/// Fold the barrier event of `entry`, at `log_index` of `group_id`, ahead
/// of its turn in the group's lane. Entries that are not barrier entries
/// and payloads that do not decode change nothing.
///
/// An earlier entry of the group can wait for this node's metadata apply,
/// and every later entry waits behind it. A barrier event names no
/// collection and needs no catalog, so it folds while the lane waits. Its
/// entry still concludes in log order, and that conclusion folds it again:
/// a second fold of an event the log already holds changes nothing. The
/// waiter, the applied counter and the durable prefix move only at the
/// conclusion.
///
/// A barrier decision never runs ahead of the lane: a leader stages only
/// once its group applied its term's first entry.
pub(super) fn prefold_barrier_entry(
    ctx: ApplyContext<'_>,
    group_id: u64,
    log_index: u64,
    entry: &crate::control::wal_replication::ReplicatedEntry,
) {
    use crate::control::wal_replication::ReplicatedWrite;
    let (txn, event) = match &entry.write {
        ReplicatedWrite::CalvinReadResult {
            epoch,
            position,
            passive_vshard,
            refused: true,
            ..
        } => (
            TxnId::new(*epoch, *position),
            BarrierEvent::ReadRefused {
                passive_vshard: *passive_vshard,
            },
        ),
        ReplicatedWrite::CalvinReadResult {
            epoch,
            position,
            passive_vshard,
            values,
            ..
        } => {
            let Ok(values) = zerompk::from_msgpack(values) else {
                // The conclusion reports the payload.
                return;
            };
            (
                TxnId::new(*epoch, *position),
                BarrierEvent::Read {
                    passive_vshard: *passive_vshard,
                    values,
                },
            )
        }
        ReplicatedWrite::CalvinSequenceEffects {
            epoch,
            position,
            source_vshard,
            plans,
            ..
        } => (
            TxnId::new(*epoch, *position),
            BarrierEvent::Sequences {
                source_vshard: *source_vshard,
                plans: plans.clone(),
            },
        ),
        ReplicatedWrite::CalvinReadTimeout {
            epoch, position, ..
        } => (TxnId::new(*epoch, *position), BarrierEvent::Timeout),
        _ => return,
    };
    let saved = fold_unless_finished(ctx, entry.vshard_id, txn, event);
    tracing::debug!(
        node_id = ctx.state.node_id,
        group_id,
        index = log_index,
        vshard_id = entry.vshard_id,
        epoch = txn.epoch,
        position = txn.position,
        saved,
        "calvin: barrier entry folded ahead of its lane"
    );
}

/// Whether `txn` finished on `vshard_id` here: its position is applied.
fn is_finished(ctx: ApplyContext<'_>, vshard_id: u32, txn: TxnId) -> bool {
    ctx.state
        .calvin
        .applied
        .get(vshard_id)
        .is_some_and(|ledger| ledger.is_applied(txn.epoch, txn.position))
}

/// Drop the buffered entries and the row of `txn` on `vshard_id`, which
/// finished. A failed remove leaves a row no barrier reads, and the
/// scheduler's stall-tick sweep removes it.
fn drop_finished(ctx: ApplyContext<'_>, vshard_id: u32, txn: TxnId) {
    ctx.state
        .calvin
        .read_results
        .vshard(vshard_id)
        .forget_txn(txn);
    if let Err(e) = barrier_store::remove_log(ctx.state.credentials.catalog(), vshard_id, txn) {
        tracing::warn!(
            vshard_id,
            epoch = txn.epoch,
            position = txn.position,
            error = %e,
            "calvin: the barrier row of a finished txn was not removed"
        );
        crate::diag::calvin_barrier_log_store_failed(
            Some(vshard_id),
            Some((txn.epoch, txn.position)),
            "remove",
            &e,
        );
    }
}

/// Save `event` in the row of `txn` on `vshard_id`, then hand it to the
/// vShard's buffer. Returns whether the row holds it. The settle pass
/// persists the row before a floor covers its entry.
///
/// A txn with an event its row lacks skips the row: the row stays a prefix
/// of the txn's events, so a restart that delivers the missing entry again
/// folds them in log order.
fn save_and_buffer(ctx: ApplyContext<'_>, vshard_id: u32, txn: TxnId, event: BarrierEvent) -> bool {
    let buffer = ctx.state.calvin.read_results.vshard(vshard_id);
    let saved = !buffer.is_unsaved(txn)
        && match barrier_store::save_event(ctx.state.credentials.catalog(), vshard_id, txn, &event)
        {
            Ok(()) => true,
            Err(e) => {
                tracing::error!(
                    vshard_id,
                    epoch = txn.epoch,
                    position = txn.position,
                    error = %e,
                    "calvin: the barrier event's row write failed; the event stays in memory"
                );
                crate::diag::calvin_barrier_log_store_failed(
                    Some(vshard_id),
                    Some((txn.epoch, txn.position)),
                    "save",
                    &e,
                );
                false
            }
        };
    buffer.push(
        txn,
        event,
        ctx.state.tuning.calvin.max_inflight_backlog,
        saved,
    );
    saved
}

#[cfg(test)]
#[path = "calvin_read_result_tests.rs"]
mod tests;
