// SPDX-License-Identifier: BUSL-1.1

//! Applier-side helpers for replicated redaction policies.
//!
//! `install_replicated_policy` / `install_replicated_drop_policy`
//! mutate the in-memory `RedactionStore` from the
//! `CatalogEntry::{PutRedactionPolicy, DeleteRedactionPolicy}` applier,
//! bypassing the normal `create_policy` path so the proposer and follower
//! paths apply identical state.

use super::store::RedactionStore;
use super::types::{RedactionPolicy, policy_key};

impl RedactionStore {
    /// Install (create-or-replace) a replicated policy into the in-memory
    /// registry. Called from the `CatalogEntry::PutRedactionPolicy`
    /// post-apply side effect on every node.
    pub fn install_replicated_policy(&self, policy: RedactionPolicy) {
        let key = policy_key(policy.tenant_id, &policy.collection, &policy.for_role);
        let mut policies = self.lock_write();
        policies.insert(key, policy);
        self.bump_version();
    }

    /// Remove a replicated policy from the in-memory registry.
    /// Returns `true` if a policy was removed.
    pub fn install_replicated_drop_policy(
        &self,
        tenant_id: u64,
        collection: &str,
        for_role: &str,
    ) -> bool {
        let key = policy_key(tenant_id, collection, for_role);
        let mut policies = self.lock_write();
        let removed = policies.remove(&key).is_some();
        self.bump_version();
        removed
    }

    /// Check whether a policy already exists for the given
    /// (tenant, collection, role). Used by the handler pre-check before
    /// proposing `PutRedactionPolicy`.
    pub fn policy_exists(&self, tenant_id: u64, collection: &str, for_role: &str) -> bool {
        let key = policy_key(tenant_id, collection, for_role);
        let policies = self.lock_read();
        policies.contains_key(&key)
    }
}

#[cfg(test)]
#[path = "replication_tests.rs"]
mod tests;
