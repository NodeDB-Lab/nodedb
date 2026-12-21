// SPDX-License-Identifier: BUSL-1.1

//! Batched descriptor lease release for explicit shutdown, admission
//! rollback, lease GC, and the background releaser.

use std::sync::Arc;

use nodedb_cluster::{AppliedIndexWatcher, DescriptorId, MetadataEntry};

use crate::control::lease::LeaseRefCount;
use crate::control::state::SharedState;
use crate::error::Error;

/// Owned release capability: the node identity and the cloneable metadata
/// handles a release needs, without the whole `SharedState`.
pub(crate) struct LeaseReleaseHandle {
    node_id: u64,
    metadata_raft: Arc<dyn crate::control::metadata_proposer::MetadataRaftHandle>,
    applied_watcher: Arc<AppliedIndexWatcher>,
    /// `tuning.network.default_deadline_secs`: the apply wait's budget
    /// outside a statement.
    default_deadline_secs: u64,
    grant_gate: Arc<tokio::sync::Mutex<()>>,
    refcounts: Arc<LeaseRefCount>,
}

impl LeaseReleaseHandle {
    /// Capture the release capability of `shared`. Fails before `start_raft`
    /// installed the metadata raft handle.
    pub(crate) fn from_shared(shared: &SharedState) -> Result<Self, Error> {
        Ok(Self {
            node_id: shared.node_id,
            metadata_raft: Arc::clone(shared.metadata_raft_handle()?),
            applied_watcher: shared.applied_index_watcher(nodedb_cluster::METADATA_GROUP_ID),
            default_deadline_secs: shared.tuning.network.default_deadline_secs,
            grant_gate: Arc::clone(&shared.lease_grant_gate),
            refcounts: Arc::clone(&shared.lease_refcount),
        })
    }

    /// Explicit release for shutdown, the public API, and tests. It is
    /// unconditional, but cannot race a grant because both operations hold the
    /// same gate through metadata apply.
    pub(crate) async fn release(&self, descriptor_ids: Vec<DescriptorId>) -> Result<(), Error> {
        let _grant_gate = self.grant_gate.lock().await;
        self.release_raw_for_node(self.node_id, descriptor_ids)
            .await
    }

    /// Release only descriptors that remain unheld when the grant gate is
    /// acquired. A new admission reserves its refcount before taking this gate,
    /// so a queued release skips that descriptor. Conversely, an admission that
    /// arrives after release waits for the gate, cache-rechecks, and re-grants.
    pub(crate) async fn release_if_unheld(
        &self,
        descriptor_ids: Vec<DescriptorId>,
    ) -> Result<(), Error> {
        let _grant_gate = self.grant_gate.lock().await;
        let unheld = descriptor_ids
            .into_iter()
            .filter(|id| self.refcounts.current(id) == 0)
            .collect();
        self.release_raw_for_node(self.node_id, unheld).await
    }

    /// Release leases held by an ARBITRARY node. Used by lease GC for
    /// nodes that left the topology (crashed/decommissioned). Does NOT take
    /// `grant_gate` (no contention with local grants — the foreign holder
    /// cannot grant anymore).
    pub(crate) async fn release_for_node(
        &self,
        node_id: u64,
        descriptor_ids: Vec<DescriptorId>,
    ) -> Result<(), Error> {
        self.release_raw_for_node(node_id, descriptor_ids).await
    }

    /// Raw metadata release for `node_id`. The self path holds `grant_gate`
    /// around it.
    async fn release_raw_for_node(
        &self,
        node_id: u64,
        descriptor_ids: Vec<DescriptorId>,
    ) -> Result<(), Error> {
        if descriptor_ids.is_empty() {
            return Ok(());
        }

        let entry = MetadataEntry::DescriptorLeaseRelease {
            node_id,
            descriptor_ids,
        };
        let raw = nodedb_cluster::encode_entry(&entry).map_err(|error| Error::Config {
            detail: format!("descriptor lease release encode: {error}"),
        })?;
        let log_index = self.metadata_raft.propose_async(raw).await?;
        let deadline = crate::control::server::shared::session::StatementDeadline::with_default(
            self.default_deadline_secs,
        )
        .instant();
        crate::control::metadata_proposer::wait::await_applied(
            &self.applied_watcher,
            log_index,
            deadline,
        )
        .await?;
        Ok(())
    }
}

/// Release every lease this node currently holds against any of
/// `descriptor_ids`. Empty input is a no-op.
///
/// Proposes one `DescriptorLeaseRelease` entry and awaits the local applied
/// watermark.
pub async fn release_leases(
    shared: &SharedState,
    descriptor_ids: Vec<DescriptorId>,
) -> Result<(), Error> {
    LeaseReleaseHandle::from_shared(shared)?
        .release(descriptor_ids)
        .await
}

/// Release this node's lease on `id` when no statement holds it, because a
/// drain on `id` has started.
///
/// An idle lease stays granted after its last statement, so without this the
/// drain waits for it to expire. A held lease stays: the drain waits for
/// its statement. Called from the drain-start apply, which must not block, so
/// the background releaser proposes the release.
///
/// The check reads the raw cache entry. The self-fence and the expiry filter
/// of `lookup_lease_for_self` gate the reuse of a lease, never its release.
/// A follower applying this entry has not yet advanced its applied index past
/// it, so the fence always reports it behind the leader here.
pub(crate) fn release_idle_on_drain(shared: &SharedState, id: &DescriptorId) {
    let granted_here = shared
        .metadata_cache
        .read()
        .unwrap_or_else(|p| p.into_inner())
        .leases
        .contains_key(&(id.clone(), shared.node_id));
    if !granted_here || shared.lease_refcount.current(id) > 0 {
        return;
    }
    shared
        .lease_runtime
        .releaser
        .submit(super::releaser::ReleaseRequest::UnheldDescriptors(vec![
            id.clone(),
        ]));
}

/// Conditionally release descriptors that have no remaining query admission.
/// Used by admission rollback, by the background releaser, and by the renewal
/// loop's release of an idle lease at expiry.
pub(crate) async fn release_unheld_leases(
    shared: &SharedState,
    descriptor_ids: Vec<DescriptorId>,
) -> Result<(), Error> {
    if descriptor_ids.is_empty() {
        return Ok(());
    }
    LeaseReleaseHandle::from_shared(shared)?
        .release_if_unheld(descriptor_ids)
        .await
}

#[cfg(test)]
#[path = "release_tests.rs"]
mod tests;
