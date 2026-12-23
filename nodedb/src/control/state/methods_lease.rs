// SPDX-License-Identifier: BUSL-1.1

//! Descriptor lease acquisition and release methods for `SharedState`.

use super::SharedState;

impl SharedState {
    /// Acquire (or re-confirm) a descriptor lease at the given
    /// version, valid for `duration` from now. This is the public
    /// API the planner and tests use to obtain a lease before reading
    /// a descriptor.
    ///
    /// Fast path returns immediately if a non-expired lease at the
    /// requested version (or higher) is already held by this node.
    /// Slow path proposes a `MetadataEntry::DescriptorLeaseGrant`
    /// through the metadata raft group and awaits the local
    /// applied watermark. See
    /// [`crate::control::lease::propose::acquire_lease`] for the
    /// full semantics.
    pub async fn acquire_descriptor_lease(
        &self,
        descriptor_id: nodedb_cluster::DescriptorId,
        version: u64,
        duration: std::time::Duration,
    ) -> crate::Result<nodedb_cluster::DescriptorLease> {
        crate::control::lease::acquire_lease(self, descriptor_id, version, duration).await
    }

    /// Release every lease this node currently holds against any
    /// of `descriptor_ids`. Used on `SIGTERM` drain and by tests.
    /// Empty input is a no-op.
    pub async fn release_descriptor_leases(
        &self,
        descriptor_ids: Vec<nodedb_cluster::DescriptorId>,
    ) -> crate::Result<()> {
        crate::control::lease::release_leases(self, descriptor_ids).await
    }

    /// Acquire the descriptor leases needed to execute a plan
    /// that reads the descriptors in `version_set`. Returns a
    /// [`crate::control::lease::QueryLeaseScope`] whose drop
    /// decrements each refcount. The lease stays granted for reuse.
    ///
    /// This is called by the pgwire handler AFTER planning
    /// (fresh or cache hit) and held through the query's
    /// execute phase. Multiple concurrent queries that share
    /// a descriptor all pay a single raft acquire (on the
    /// first-holder call).
    ///
    /// Admission is fail-closed: under the process-wide admission gate every
    /// descriptor is checked for an active drain and receives an exact-version
    /// refcount reservation. Every requested version is verified only after the
    /// gate is released, so the metadata applier can install a queued drain
    /// while a grant is waiting for raft. Any error rolls back the whole
    /// attempted admission; callers never receive a partial or unleased scope.
    /// A cancelled admission gives its reservations back and hands the release
    /// of every idle lease to the background releaser.
    ///
    /// A rejection caused by an active drain surfaces as
    /// `Error::RetryableSchemaChanged`, so client-facing callers can wrap this
    /// call and their planning call in one `retry_on_schema_change` unit and
    /// absorb a drain that starts between them. Every other failure keeps its
    /// own type and is terminal.
    pub async fn acquire_plan_lease_scope(
        &self,
        version_set: &crate::control::planner::descriptor_set::DescriptorVersionSet,
    ) -> crate::Result<crate::control::lease::QueryLeaseScope> {
        use crate::control::lease::admission::PendingAdmission;
        use crate::control::lease::{DEFAULT_LEASE_DURATION, QueryLeaseScope};
        if version_set.is_empty() {
            return Ok(QueryLeaseScope::empty());
        }

        let mut admission = PendingAdmission::new(self);
        let drained = {
            // This gate only establishes admission order. It is released
            // before any raft proposal, apply wait, or local lease installation.
            let _admission_gate = self
                .lease_admission_gate
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            let mut drained = None;
            for (id, version) in version_set.iter() {
                if let Err(error) = crate::control::lease::ensure_not_draining(self, id, version) {
                    drained = Some(error);
                    break;
                }
                admission.reserve(id, version);
            }
            drained
        };
        if let Some(error) = drained {
            admission.rollback().await;
            return Err(error);
        }

        // Every admitted descriptor verifies its requested version. The grant
        // gate inside this helper makes concurrent cache misses/upgrades safe.
        let held = admission.held().to_vec();
        for (id, version) in held {
            if let Err(error) = crate::control::lease::acquire_lease_after_admission(
                self,
                id,
                version,
                DEFAULT_LEASE_DURATION,
            )
            .await
            {
                admission.rollback().await;
                return Err(error);
            }
        }
        let stamps = version_set
            .iter_stamps()
            .map(|(id, stamp)| (id.clone(), stamp))
            .collect();
        admission.into_scope(stamps).await
    }

    /// Look up a single lease by `(descriptor_id, this_node_id)`,
    /// filtering expired records. Used by tests and by the planner
    /// to short-circuit when a fresh lease already exists. Returns
    /// `None` if absent, past expiry, or self-fenced: metadata-leader
    /// contact is older than `LEASE_SELF_FENCE_WINDOW`.
    pub fn lookup_lease_for_self(
        &self,
        descriptor_id: &nodedb_cluster::DescriptorId,
    ) -> Option<nodedb_cluster::DescriptorLease> {
        if crate::control::lease::lease_use_is_fenced(self) {
            return None;
        }
        let now = self.hlc_clock.peek();
        let cache = self
            .metadata_cache
            .read()
            .unwrap_or_else(|p| p.into_inner());
        cache
            .leases
            .get(&(descriptor_id.clone(), self.node_id))
            .filter(|l| l.expires_at > now)
            .cloned()
    }
}

#[cfg(test)]
#[path = "methods_lease_tests.rs"]
mod tests;
