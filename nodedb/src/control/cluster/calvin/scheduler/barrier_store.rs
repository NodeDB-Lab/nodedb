// SPDX-License-Identifier: BUSL-1.1

//! The stored dependent-read barrier log of each txn on each vShard.
//!
//! The data-group apply loop concludes a barrier entry as durably applied
//! only once its row in `_system.calvin_barrier_logs` holds the event. The
//! durable applied floor of a group asserts that every entry at or below it
//! is durable, and boot resumes Raft delivery above it. So an entry below
//! the floor is never delivered again, and its row is what a barrier of the
//! txn reads after a restart.
//!
//! A saved event is visible at once and durable before the floor that
//! covers it: [`save_event`] commits without persisting, and the apply
//! loop's settle pass runs [`persist_pending`] before it saves any floor.
//!
//! - [`restore_at_boot`] marks the txn of every stored row stored in its
//!   vShard's buffer, and removes the rows of finished txns;
//! - [`capture_group`] and [`install_group`] carry the rows of a data group's
//!   unfinished txns in its snapshot, for the entries the snapshot covers;
//! - the scheduler removes a txn's row once the txn finished, and
//!   [`sweep_finished`] removes on its stall tick each finished txn's row
//!   that removal missed.

use std::collections::{BTreeMap, BTreeSet};

use super::applied_ledger::CalvinAppliedLedger;
use super::barrier_log::{BarrierEvent, BarrierLog};
use super::lock::TxnId;
use crate::control::security::catalog::SystemCatalog;
use crate::control::security::catalog::calvin_barrier_logs::StoredBarrierLog;
use crate::control::state::SharedState;
use crate::types::CutBarrierLog;

/// Fold `event` into the stored row of `txn` on `vshard_id`. An event the
/// row's log does not take, a copy it holds or one after its timeout,
/// writes nothing.
///
/// The row is visible at once. It is durable after the next
/// [`persist_pending`].
pub fn save_event(
    catalog: &SystemCatalog,
    vshard_id: u32,
    txn: TxnId,
    event: &BarrierEvent,
) -> crate::Result<()> {
    catalog.fold_calvin_barrier_log(vshard_id, txn.epoch, txn.position, |held| {
        let mut log = match held {
            Some(bytes) => BarrierLog::from_bytes(bytes)?,
            None => BarrierLog::default(),
        };
        if held.is_some() && !log.accepts(event) {
            return Ok(None);
        }
        log.note(event.clone());
        log.to_bytes().map(Some)
    })
}

/// Persist every row [`save_event`] wrote since the last persist, in one
/// durable commit. On an error the rows stay pending for the next call.
pub fn persist_pending(catalog: &SystemCatalog) -> crate::Result<()> {
    catalog.persist_calvin_barrier_logs()
}

/// The stored log of `txn` on `vshard_id`. A txn with no row has an empty
/// log.
pub fn load_log(catalog: &SystemCatalog, vshard_id: u32, txn: TxnId) -> crate::Result<BarrierLog> {
    match catalog.load_calvin_barrier_log(vshard_id, txn.epoch, txn.position)? {
        Some(bytes) => BarrierLog::from_bytes(&bytes),
        None => Ok(BarrierLog::default()),
    }
}

/// Remove the stored row of `txn` on `vshard_id`, which finished.
pub fn remove_log(catalog: &SystemCatalog, vshard_id: u32, txn: TxnId) -> crate::Result<()> {
    catalog.remove_calvin_barrier_logs(&[(vshard_id, txn.epoch, txn.position)])
}

/// Remove every stored row of `vshard_id` whose txn `ledger` marks applied.
/// Returns how many rows went.
///
/// A finished txn's row stays when its removal at the finish failed, or
/// when its event was saved while the txn finished. The scheduler runs this
/// on its stall tick, so such a row goes while the node runs, and a failed
/// pass retries on the next tick.
pub fn sweep_finished(
    catalog: &SystemCatalog,
    vshard_id: u32,
    ledger: &CalvinAppliedLedger,
) -> crate::Result<usize> {
    let finished: Vec<(u32, u64, u32)> = catalog
        .load_calvin_barrier_logs(Some(&BTreeSet::from([vshard_id])))?
        .into_iter()
        .filter(|row| ledger.is_applied(row.epoch, row.position))
        .map(|row| (row.vshard_id, row.epoch, row.position))
        .collect();
    catalog.remove_calvin_barrier_logs(&finished)?;
    Ok(finished.len())
}

/// Whether `shared`'s ledger of `vshard_id` holds `(epoch, position)`.
pub(super) fn is_applied(shared: &SharedState, vshard_id: u32, epoch: u64, position: u32) -> bool {
    shared
        .calvin
        .applied
        .get(vshard_id)
        .is_some_and(|ledger| ledger.is_applied(epoch, position))
}

/// Mark the txn of every stored row stored in its vShard's buffer, and
/// remove the rows of finished txns. Boot runs this once the applied
/// ledgers are filled, before the data-group apply loop and the schedulers
/// start.
///
/// Returns the vShards that still hold rows. The first scheduler reconcile
/// purges those this node no longer hosts.
pub fn restore_at_boot(shared: &SharedState) -> crate::Result<BTreeSet<u32>> {
    let catalog = shared.credentials.catalog();
    let mut finished = Vec::new();
    let mut waiting: BTreeMap<u32, Vec<TxnId>> = BTreeMap::new();
    for row in catalog.load_calvin_barrier_logs(None)? {
        if is_applied(shared, row.vshard_id, row.epoch, row.position) {
            finished.push((row.vshard_id, row.epoch, row.position));
        } else {
            waiting
                .entry(row.vshard_id)
                .or_default()
                .push(TxnId::new(row.epoch, row.position));
        }
    }
    catalog.remove_calvin_barrier_logs(&finished)?;
    let holding: BTreeSet<u32> = waiting.keys().copied().collect();
    for (vshard_id, txns) in waiting {
        shared
            .calvin
            .read_results
            .vshard(vshard_id)
            .mark_stored(txns);
    }
    Ok(holding)
}

/// The stored rows of the unfinished txns of `vshards`, for a snapshot of
/// their data group. The caller fences the group's apply, so the rows hold
/// exactly the barrier entries at or below the snapshot's index.
///
/// Fails when a vShard holds an event its row lacks: the rows do not hold
/// every entry the snapshot covers. The build retries on the next
/// heartbeat.
pub fn capture_group(
    shared: &SharedState,
    vshards: &BTreeSet<u32>,
) -> crate::Result<Vec<CutBarrierLog>> {
    if let Some(vshard_id) = vshards
        .iter()
        .copied()
        .find(|vshard_id| shared.calvin.read_results.vshard(*vshard_id).has_unsaved())
    {
        return Err(crate::Error::Internal {
            detail: format!(
                "snapshot build: vShard {vshard_id} holds a dependent-read barrier event its \
                 stored row lacks; the build retries on the next heartbeat"
            ),
        });
    }
    let rows = shared
        .credentials
        .catalog()
        .load_calvin_barrier_logs(Some(vshards))?;
    Ok(rows
        .into_iter()
        .filter(|row| !is_applied(shared, row.vshard_id, row.epoch, row.position))
        .map(|row| CutBarrierLog {
            vshard_id: row.vshard_id,
            epoch: row.epoch,
            position: row.position,
            log: row.log,
        })
        .collect())
}

/// Install `logs`, the rows a snapshot of the data group of `vshards`
/// carries: they replace this node's rows of `vshards`, and each vShard's
/// buffer holds their txns as stored.
pub fn install_group(
    shared: &SharedState,
    vshards: &BTreeSet<u32>,
    logs: Vec<CutBarrierLog>,
) -> crate::Result<()> {
    let rows: Vec<StoredBarrierLog> = logs
        .into_iter()
        .filter(|log| vshards.contains(&log.vshard_id))
        .map(|log| StoredBarrierLog {
            vshard_id: log.vshard_id,
            epoch: log.epoch,
            position: log.position,
            log: log.log,
        })
        .collect();
    shared
        .credentials
        .catalog()
        .replace_calvin_barrier_logs(vshards, &rows)?;
    for vshard_id in vshards {
        let stored: BTreeSet<TxnId> = rows
            .iter()
            .filter(|row| row.vshard_id == *vshard_id)
            .map(|row| TxnId::new(row.epoch, row.position))
            .collect();
        shared
            .calvin
            .read_results
            .vshard(*vshard_id)
            .reset_to_stored(stored);
    }
    Ok(())
}

/// Remove every row of `vshard_id`, which left this node, and its buffer.
pub fn forget_vshard(shared: &SharedState, vshard_id: u32) -> crate::Result<()> {
    shared.calvin.read_results.forget(vshard_id);
    shared
        .credentials
        .catalog()
        .replace_calvin_barrier_logs(&BTreeSet::from([vshard_id]), &[])
}

#[cfg(test)]
#[path = "barrier_store_tests.rs"]
mod tests;
