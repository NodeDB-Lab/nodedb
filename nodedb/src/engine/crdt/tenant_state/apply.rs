// SPDX-License-Identifier: BUSL-1.1

//! Delta apply paths: Raft-committed import and peer-validated upsert.

use loro::LoroValue;

use nodedb_crdt::pre_validate::{self, PreValidationResult};
use nodedb_crdt::validator::ProposedChange;

use super::core::{TenantCrdtEngine, TenantRowLookup, loro_root};

impl TenantCrdtEngine {
    /// Pre-validate a proposed change (fast-reject before Raft).
    pub fn pre_validate(
        &self,
        change: &ProposedChange,
        crs: &nodedb_crs::CrsContext<'_>,
    ) -> PreValidationResult {
        let view = TenantRowLookup {
            collections: &self.collections,
            array_surrogate_ids: &self.array_surrogate_ids,
        };
        pre_validate::pre_validate(&self.validator, &view, change, crs)
    }

    /// Test-only raw import used to seed transaction rollback fixtures.
    ///
    /// Production applies always go through the validated / authenticated paths
    /// ([`Self::apply_committed_delta_validated`] /
    /// [`Self::apply_committed_delta_authenticated`]), which apply into a
    /// detached candidate and enforce constraints and signing before any
    /// authoritative state moves — so no unvalidated peer delta can mutate it.
    #[cfg(test)]
    pub(crate) fn apply_committed_delta(
        &mut self,
        collection: &str,
        delta: &[u8],
    ) -> crate::Result<()> {
        self.state_mut(collection)?
            .import(delta)
            .map(|_admission| ())
            .map_err(crate::Error::Crdt)
    }

    /// Validate and attempt to apply a delta from a peer.
    ///
    /// If constraints are violated, the delta is routed to the DLQ.
    /// Returns `Ok(())` on success, or the constraint violation error.
    pub fn validate_and_apply(
        &mut self,
        peer_id: u64,
        auth: nodedb_crdt::CrdtAuthContext,
        change: &ProposedChange,
        delta_bytes: Vec<u8>,
        crs: &nodedb_crs::CrsContext<'_>,
    ) -> crate::Result<()> {
        let mut resolved = change.clone();
        // Tenant-wide view over all collections + array surrogates. The view
        // borrows `self.collections` / `self.array_surrogate_ids` immutably
        // while `self.validator` is borrowed mutably — disjoint fields, so both
        // borrows coexist. The view borrow ends before the upsert below.
        {
            let view = TenantRowLookup {
                collections: &self.collections,
                array_surrogate_ids: &self.array_surrogate_ids,
            };
            self.validator
                .validate_or_reject(&view, peer_id, auth, &mut resolved, delta_bytes, crs)
                .map_err(crate::Error::Crdt)?;
        }

        let fields: Vec<(&str, LoroValue)> = resolved
            .fields
            .iter()
            .map(|(k, v)| (k.as_str(), v.clone()))
            .collect();

        let root = loro_root(&resolved.collection);
        self.state_mut(&resolved.collection)?
            .upsert(root, &resolved.row_id, &fields)
            .map_err(crate::Error::Crdt)
    }
}

#[cfg(test)]
#[path = "apply_tests.rs"]
mod tests;
