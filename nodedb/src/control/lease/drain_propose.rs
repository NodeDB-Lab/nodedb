// SPDX-License-Identifier: BUSL-1.1

//! Descriptor lease drain proposer flow.
//!
//! 1. Propose `DescriptorDrainStart`. Every node's applier installs it into
//!    `shared.lease_drain`, so `force_refresh_lease` then rejects new acquires
//!    at the drained version.
//! 2. Count `metadata_cache.leases` entries and local holds on the same
//!    descriptor at `version <= up_to_version`, again at each hold or lease
//!    change. Return once none remain.
//! 3. On deadline, propose `DescriptorDrainEnd` so the cluster can progress,
//!    then return the timeout error.
//!
//! The happy path emits no `DescriptorDrainEnd`: the following `Put*` carries
//! the new version and the applier's post-apply hook ends the
//! [`DrainOwner::Ddl`] drain on every node. That saves a raft round-trip per
//! DDL. Every drain has an owner, and each end removes only its own owner's
//! drain, so a DDL never ends a `MOVE TENANT` or materializer drain.

use std::time::{Duration, Instant};

use nodedb_cluster::{DescriptorId, DrainOwner, MetadataEntry, encode_entry};
use nodedb_types::Hlc;

use crate::control::state::SharedState;
use crate::error::Error;

/// The longest the drain wait sleeps between counts with no hold or lease
/// change. Expiry and holder death end a lease with no event to wake it.
pub(super) const POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Grace added to the lease duration for the `expires_at` stamped on a drain
/// entry. `is_draining` never reads it, so it affects observability only.
const DRAIN_TTL_GRACE: Duration = Duration::from_secs(30);

/// The `DescriptorDrainStart` entry of a drain of `id` under `owner`.
pub(super) fn drain_start_entry(
    shared: &SharedState,
    id: &DescriptorId,
    owner: &DrainOwner,
    up_to_version: u64,
    max_wait: Duration,
) -> MetadataEntry {
    let now_hlc = shared.hlc_clock.now();
    let ttl_ns: u64 = (max_wait + DRAIN_TTL_GRACE)
        .as_nanos()
        .try_into()
        .unwrap_or(u64::MAX);
    MetadataEntry::DescriptorDrainStart {
        descriptor_id: id.clone(),
        up_to_version,
        expires_at: Hlc::new(now_hlc.wall_ns.saturating_add(ttl_ns), 0),
        proposer_node_id: shared.node_id,
        owner: owner.clone(),
    }
}

/// One poll of a drain wait: `true` once no matching lease remains, an error
/// once `deadline` passed with some still held, `false` otherwise.
pub(super) fn drained_or_timed_out(
    shared: &SharedState,
    id: &DescriptorId,
    up_to_version: u64,
    max_wait: Duration,
    own_holds: u32,
    deadline: Instant,
) -> Result<bool, Error> {
    let remaining = count_matching_leases(shared, id, up_to_version, own_holds);
    if remaining == 0 {
        return Ok(true);
    }
    if Instant::now() >= deadline {
        return Err(Error::Config {
            detail: format!(
                "descriptor lease drain timed out after {max_wait:?} \
                 waiting for {id:?} up to version {up_to_version} \
                 (still held: {remaining})"
            ),
        });
    }
    Ok(false)
}

/// Count leases and admission reservations on `id` at `version <=
/// up_to_version`. `0` means the drain has cleared; a nonzero value is
/// diagnostic only, so it saturates rather than overflowing.
///
/// Three filters drop leases whose holder can no longer use them. A crashed
/// node never releases its leases, so without them every DDL on those
/// descriptors waits out the full lease duration.
///
/// - Non-member holders are dropped. Missing topology treats every holder as a
///   member, so the filter only drops holds it is certain about.
/// - Expired leases are dropped. A live holder never has one: the renewal loop
///   re-acquires before expiry.
/// - A SWIM-Dead holder's leases are dropped only on the metadata leader, once
///   [`nodedb_cluster::DEAD_HOLDER_LEASE_GRACE`] has passed since it went Dead
///   and the leader has seen no Raft response from it for
///   [`nodedb_cluster::DEAD_HOLDER_RAFT_SILENCE`]. By then the holder has
///   self-fenced, or it still hears the leader and applies the release. Any
///   other drainer waits for the leader's lease GC to release them.
///
/// `expires_at.wall_ns` is stamped on the holder's own wall clock. A lease
/// held by another node therefore stays live until
/// [`nodedb_types::MAX_CLOCK_SKEW_NS`] past it. This node's own leases get no
/// margin. A live hold on THIS node is also counted through `lease_refcount`,
/// which expiry never touches.
///
/// Expiry compares against wall time, not [`HlcClock::peek`]: `peek` stays
/// frozen on a quiet cluster, which finds every lease unexpired and
/// reinstates the wedge — and an idle cluster is exactly when a crashed node's
/// leases are the only ones left.
///
/// `own_holds` excludes that many local refcount units — the requester's own —
/// from both the refcount safety net and this node's replicated cache entry,
/// but only once no other local holder remains.
fn count_matching_leases(
    shared: &SharedState,
    id: &DescriptorId,
    up_to_version: u64,
    own_holds: u32,
) -> usize {
    let instant = Instant::now();
    let now = nodedb_cluster::LeaseNow {
        wall_ns: nodedb_types::wall_now_ns(),
        instant,
        // Reading the leader term takes the raft coordinator lock, so skip
        // it unless some holder can qualify for early release.
        metadata_leader_term: if shared
            .lease_runtime
            .holder_liveness
            .any_dead_grace_elapsed(instant)
        {
            metadata_leader_term(shared)
        } else {
            None
        },
    };
    let other_local_holds = shared
        .lease_refcount
        .current_at_or_below(id, up_to_version)
        .saturating_sub(own_holds);
    // Only the requester's own hold is left locally: its replicated cache
    // entry on this node is the very lease it is about to supersede, not a
    // conflicting holder, so it must not block the requester's own drain.
    let self_only = own_holds > 0 && other_local_holds == 0;
    let cache = shared
        .metadata_cache
        .read()
        .unwrap_or_else(|p| p.into_inner());
    let metadata_holds = cache
        .leases
        .iter()
        .filter(|((lid, holder), l)| {
            lid == id
                && l.version <= up_to_version
                && shared.lease_runtime.holder_liveness.lease_is_live(
                    *holder,
                    shared.node_id,
                    l.expires_at.wall_ns,
                    &now,
                )
                && lease_holder_is_member(shared, *holder)
                && !(self_only && *holder == shared.node_id)
        })
        .count();
    drop(cache);

    if other_local_holds == 0 {
        metadata_holds
    } else {
        metadata_holds.saturating_add(1)
    }
}

/// This node's metadata-group term while it leads the group, else `None`.
fn metadata_leader_term(shared: &SharedState) -> Option<u64> {
    shared
        .lease_runtime
        .metadata_leader_term
        .get()
        .and_then(|term| term())
}

/// Whether `node_id` is a current cluster member. Missing topology treats
/// every holder as a member.
fn lease_holder_is_member(shared: &SharedState, node_id: u64) -> bool {
    match &shared.cluster_topology {
        Some(topo) => topo
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .contains(node_id),
        None => true,
    }
}

/// Encode a drain variant for the metadata group.
pub(super) fn encode_drain(entry: &MetadataEntry, operation: &str) -> Result<Vec<u8>, Error> {
    encode_entry(entry).map_err(|e| Error::Config {
        detail: format!("descriptor drain {operation} encode: {e}"),
    })
}

#[cfg(test)]
#[path = "drain_propose_tests.rs"]
mod tests;
