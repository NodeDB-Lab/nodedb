// SPDX-License-Identifier: BUSL-1.1

//! In-memory retention policy registry.
//!
//! Loaded from the system catalog on startup. All mutations go through
//! catalog first, then update this registry for fast runtime access.

use std::collections::HashMap;
use std::sync::RwLock;

use super::types::RetentionPolicyDef;

/// Thread-safe in-memory registry of retention policies.
///
/// Keyed by `(database_id, tenant_id, policy_name)`. Lives on the Control
/// Plane (`Send + Sync`).
pub struct RetentionPolicyRegistry {
    policies: RwLock<HashMap<(u64, u64, String), RetentionPolicyDef>>,
}

impl RetentionPolicyRegistry {
    /// Create an empty registry.
    pub fn new() -> Self {
        Self {
            policies: RwLock::new(HashMap::new()),
        }
    }

    /// Bulk-load policies from catalog on startup.
    pub fn load(&self, defs: Vec<RetentionPolicyDef>) {
        let mut map = self.policies.write().expect("registry lock poisoned");
        map.clear();
        for def in defs {
            let key = (def.database_id, def.tenant_id, def.name.clone());
            map.insert(key, def);
        }
    }

    /// Register a new or updated policy.
    pub fn register(&self, def: RetentionPolicyDef) {
        let key = (def.database_id, def.tenant_id, def.name.clone());
        self.policies
            .write()
            .expect("registry lock poisoned")
            .insert(key, def);
    }

    /// Remove a policy.
    pub fn unregister(&self, database_id: u64, tenant_id: u64, name: &str) {
        self.policies
            .write()
            .expect("registry lock poisoned")
            .remove(&(database_id, tenant_id, name.to_string()));
    }

    /// Get a policy by name.
    pub fn get(&self, database_id: u64, tenant_id: u64, name: &str) -> Option<RetentionPolicyDef> {
        self.policies
            .read()
            .expect("registry lock poisoned")
            .get(&(database_id, tenant_id, name.to_string()))
            .cloned()
    }

    /// Get the policy for a specific collection.
    pub fn get_for_collection(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
    ) -> Option<RetentionPolicyDef> {
        self.policies
            .read()
            .expect("registry lock poisoned")
            .values()
            .find(|p| {
                p.database_id == database_id
                    && p.tenant_id == tenant_id
                    && p.collection == collection
            })
            .cloned()
    }

    /// List all enabled policies (all tenants).
    pub fn list_all_enabled(&self) -> Vec<RetentionPolicyDef> {
        self.policies
            .read()
            .expect("registry lock poisoned")
            .values()
            .filter(|p| p.enabled)
            .cloned()
            .collect()
    }

    /// List all policies (all tenants, enabled and disabled).
    /// Used by the recovery verifier.
    pub fn list_all(&self) -> Vec<RetentionPolicyDef> {
        self.policies
            .read()
            .expect("registry lock poisoned")
            .values()
            .cloned()
            .collect()
    }

    /// Clear and reload from catalog. Used by the recovery verifier repair path.
    pub fn clear_and_reload(
        &self,
        catalog: &crate::control::security::catalog::types::SystemCatalog,
    ) -> crate::Result<()> {
        let fresh = catalog.load_all_retention_policies()?;
        let mut map = self.policies.write().expect("registry lock poisoned");
        map.clear();
        for p in fresh {
            let key = (p.database_id, p.tenant_id, p.name.clone());
            map.insert(key, p);
        }
        Ok(())
    }

    /// List all policies for a tenant.
    pub fn list_for_tenant(&self, tenant_id: u64) -> Vec<RetentionPolicyDef> {
        self.policies
            .read()
            .expect("registry lock poisoned")
            .values()
            .filter(|p| p.tenant_id == tenant_id)
            .cloned()
            .collect()
    }

    /// List all policies for a tenant within a single database.
    ///
    /// Used by `SHOW RETENTION POLICIES`, which must not leak policies from
    /// other databases the tenant exists in into the current session.
    pub fn list_for_tenant_in_database(
        &self,
        database_id: u64,
        tenant_id: u64,
    ) -> Vec<RetentionPolicyDef> {
        self.policies
            .read()
            .expect("registry lock poisoned")
            .values()
            .filter(|p| p.database_id == database_id && p.tenant_id == tenant_id)
            .cloned()
            .collect()
    }
}

impl Default for RetentionPolicyRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
#[path = "registry_tests.rs"]
mod tests;
