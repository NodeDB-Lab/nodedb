// SPDX-License-Identifier: BUSL-1.1

//! Forget the stored Calvin state of the vShards this node left.
//!
//! A vShard that left keeps no applied positions, base, dependent-read
//! barrier rows or frozen replies here. A forget that fails leaves the
//! vShard in `CalvinLocalState::forget_pending`, and every scheduler
//! reconcile pass retries it. Boot adds every vShard that holds any stored
//! Calvin state.
//!
//! Every reconcile pass also adds each vShard that holds frozen replies. The
//! apply loop can store a reply after its vShard left, and a vShard can hold
//! rows with no scheduler here. So no row of an unreplicated vShard outlives
//! the next pass.
//!
//! A pending vShard whose group lists this node as a voter or learner
//! leaves the set with no forget: its state belongs to that membership.
//!
//! No pass forgets before boot recovery sets
//! `SharedState::data_groups_replayed`. Until every mounted data group
//! applied its committed log, a group can still re-apply a conf change, so
//! the routing table can omit a group this node replicates.

use std::collections::BTreeSet;
use std::sync::RwLock;

use nodedb_cluster::RoutingTable;

use crate::control::cluster::calvin::scheduler::{
    NOT_YET_APPLIED_EPOCH, barrier_store, frozen_replies,
};
use crate::control::cluster::calvin_snapshot;
use crate::control::state::SharedState;

/// Add to the pending set every vShard with stored Calvin state at boot:
/// `holding_rows`, the vShards with barrier rows, and every vShard with an
/// applied ledger or a base. Boot runs this once both are loaded.
pub fn seed_at_boot(shared: &SharedState, holding_rows: BTreeSet<u32>) {
    let mut seeded = holding_rows;
    seeded.extend(
        shared
            .calvin
            .applied
            .snapshot_all()
            .into_iter()
            // A reset ledger holds no applied position.
            .filter(|state| {
                state.fully_applied_epoch != NOT_YET_APPLIED_EPOCH || !state.tail.is_empty()
            })
            .map(|state| state.vshard_id),
    );
    seeded.extend(shared.calvin.bases.vshards());
    shared
        .calvin
        .forget_pending
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .extend(seeded);
}

/// The vShards of every Raft group that lists `node_id` as a voter or a
/// learner, sorted. A learner applies the group's entries, so it holds the
/// group's Calvin state too.
pub fn replicated_vshards(routing: &RwLock<RoutingTable>, node_id: u64) -> Vec<u32> {
    let routing = routing.read().unwrap_or_else(|p| p.into_inner());
    let mut vshards = Vec::new();
    for (group_id, info) in routing.group_members() {
        if info.members.contains(&node_id) || info.learners.contains(&node_id) {
            vshards.extend(routing.vshards_for_group(*group_id));
        }
    }
    vshards.sort_unstable();
    vshards.dedup();
    vshards
}

/// Whether the routing table names every group this node replicates: boot
/// recovery saw every mounted data group apply its committed log.
fn membership_settled(shared: &SharedState) -> bool {
    shared
        .data_groups_replayed
        .load(std::sync::atomic::Ordering::Acquire)
}

/// Forget the stored Calvin state of `left`, the vShards this node no
/// longer hosts. Each vShard whose forget fails waits in the pending set.
pub fn forget_left_vshards(shared: &SharedState, left: &[u32]) {
    if left.is_empty() {
        return;
    }
    let state_forgotten = calvin_snapshot::forget_left(shared, left).is_ok();
    let mut failed = Vec::new();
    for &vshard_id in left {
        let rows_forgotten = forget_rows(shared, vshard_id);
        if !state_forgotten || !rows_forgotten {
            failed.push(vshard_id);
        }
    }
    if failed.is_empty() {
        return;
    }
    shared
        .calvin
        .forget_pending
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .extend(failed);
}

/// Retry the forget of every pending vShard. `replicated` is sorted: the
/// vShards of every group that lists this node as a voter or learner. A
/// replicated vShard leaves the set with no forget, and a forgotten one
/// leaves it. Before membership settles, the pass changes nothing.
pub fn retry_pending_forgets(shared: &SharedState, replicated: &[u32]) {
    if !membership_settled(shared) {
        return;
    }
    add_frozen_reply_vshards(shared);
    let pending: Vec<u32> = shared
        .calvin
        .forget_pending
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .iter()
        .copied()
        .collect();
    if pending.is_empty() {
        return;
    }
    let mut settled = Vec::new();
    for vshard_id in pending {
        if replicated.binary_search(&vshard_id).is_ok() {
            settled.push(vshard_id);
            continue;
        }
        // Both forgets are idempotent, so a retry runs both.
        let state_forgotten = calvin_snapshot::forget_left(shared, &[vshard_id]).is_ok();
        let rows_forgotten = forget_rows(shared, vshard_id);
        if state_forgotten && rows_forgotten {
            tracing::info!(
                vshard_id,
                "calvin: the stored state of a vShard that left is forgotten"
            );
            settled.push(vshard_id);
        }
    }
    let mut set = shared
        .calvin
        .forget_pending
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    for vshard_id in settled {
        set.remove(&vshard_id);
    }
}

/// Add every vShard that holds frozen replies to the pending set. A failed
/// read adds none, and the next pass reads again.
fn add_frozen_reply_vshards(shared: &SharedState) {
    match frozen_replies::stored_vshards(shared.credentials.catalog()) {
        Ok(vshards) => shared
            .calvin
            .forget_pending
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .extend(vshards),
        Err(e) => {
            tracing::warn!(
                error = %e,
                "calvin: the vShards holding frozen replies do not read; the next reconcile \
                 pass reads again"
            );
        }
    }
}

/// Remove every barrier row, every frozen reply and the buffers of
/// `vshard_id`. Returns whether the rows went.
fn forget_rows(shared: &SharedState, vshard_id: u32) -> bool {
    let barriers = match barrier_store::forget_vshard(shared, vshard_id) {
        Ok(()) => true,
        Err(e) => {
            tracing::warn!(
                vshard_id,
                error = %e,
                "calvin: the barrier rows of a vShard that left were not removed; the next \
                 reconcile pass retries"
            );
            crate::diag::calvin_barrier_log_store_failed(Some(vshard_id), None, "forget", &e);
            false
        }
    };
    let frozen = match frozen_replies::forget_vshard(shared, vshard_id) {
        Ok(()) => true,
        Err(e) => {
            tracing::warn!(
                vshard_id,
                error = %e,
                "calvin: the frozen replies of a vShard that left were not removed; the next \
                 reconcile pass retries"
            );
            crate::diag::calvin_frozen_reply_store_failed(vshard_id, None, "forget", &e);
            false
        }
    };
    barriers && frozen
}

#[cfg(test)]
#[path = "left_vshard_forget_tests.rs"]
mod tests;
