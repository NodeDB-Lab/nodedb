// SPDX-License-Identifier: BUSL-1.1

//! In-memory custom type registry (Control Plane, `Send + Sync`).
//!
//! Loaded from the system catalog on startup. Updated by DDL handlers.
//! The registry is the single source of truth for duplicate detection,
//! SHOW TYPES queries, and drop-protection checks.
//!
//! Entries key on `(database_id, tenant_id, type_name)`, matching the catalog
//! row. One tenant can hold the same type name in two databases.
//!
//! The registry holds no OID counter. A pgwire client reads an OID as the
//! identity of one type, so a per-process counter hands two nodes the same
//! value for two distinct types. OIDs come from the durable counter in
//! [`crate::control::security::catalog::custom_type_oid_hwm`], which every
//! node advances from the same applied catalog entry.

use std::collections::HashMap;
use std::sync::RwLock;

use crate::control::security::catalog::{CustomTypeDef, StoredCustomType};

/// In-memory custom type registry.
pub struct CustomTypeRegistry {
    /// `(database_id, tenant_id, type_name)` → `StoredCustomType`.
    by_name: RwLock<HashMap<(u64, u64, String), StoredCustomType>>,
}

impl CustomTypeRegistry {
    pub fn new() -> Self {
        Self {
            by_name: RwLock::new(HashMap::new()),
        }
    }

    /// Insert or replace a type in the registry.
    ///
    /// `def` must be the record the catalog wrote, not the one a handler
    /// proposed: only the catalog knows the assigned OID.
    pub fn register(&self, def: StoredCustomType) {
        let key = (def.database_id, def.tenant_id, def.name.clone());
        let mut map = self.by_name.write().unwrap_or_else(|p| p.into_inner());
        map.insert(key, def);
    }

    /// Remove a custom type. Returns `true` if it existed.
    pub fn unregister(&self, database_id: u64, tenant_id: u64, name: &str) -> bool {
        let key = (database_id, tenant_id, name.to_string());
        let mut map = self.by_name.write().unwrap_or_else(|p| p.into_inner());
        map.remove(&key).is_some()
    }

    /// Check whether a type exists in one database.
    pub fn exists(&self, database_id: u64, tenant_id: u64, name: &str) -> bool {
        let key = (database_id, tenant_id, name.to_string());
        let map = self.by_name.read().unwrap_or_else(|p| p.into_inner());
        map.contains_key(&key)
    }

    /// Get a type by name.
    pub fn get(&self, database_id: u64, tenant_id: u64, name: &str) -> Option<StoredCustomType> {
        let key = (database_id, tenant_id, name.to_string());
        let map = self.by_name.read().unwrap_or_else(|p| p.into_inner());
        map.get(&key).cloned()
    }

    /// List every type of one tenant in one database.
    pub fn list_for_tenant(&self, database_id: u64, tenant_id: u64) -> Vec<StoredCustomType> {
        let map = self.by_name.read().unwrap_or_else(|p| p.into_inner());
        map.values()
            .filter(|t| t.database_id == database_id && t.tenant_id == tenant_id)
            .cloned()
            .collect()
    }

    /// Return the pg OID for a named type, or `None` if unknown.
    pub fn oid_for(&self, database_id: u64, tenant_id: u64, name: &str) -> Option<u32> {
        self.get(database_id, tenant_id, name).map(|t| t.oid)
    }

    /// Validate that `value` is a legal label for the enum type `name`.
    /// Returns `Ok(())` if valid or if the type is not an enum.
    /// Returns `Err(invalid_label)` if the type exists but the label is not in it.
    pub fn validate_enum_label(
        &self,
        database_id: u64,
        tenant_id: u64,
        type_name: &str,
        value: &str,
    ) -> Result<(), String> {
        match self.get(database_id, tenant_id, type_name) {
            Some(StoredCustomType {
                def: CustomTypeDef::Enum { labels },
                ..
            }) => {
                if labels.iter().any(|l| l == value) {
                    Ok(())
                } else {
                    Err(format!(
                        "invalid input value for enum \"{type_name}\": \"{value}\""
                    ))
                }
            }
            _ => Ok(()),
        }
    }

    /// Reload from catalog. Used at startup and by recovery verifier.
    pub fn reload_from_catalog(
        &self,
        catalog: &crate::control::security::catalog::SystemCatalog,
    ) -> crate::Result<()> {
        let fresh = catalog.load_all_custom_types()?;
        let mut map = self.by_name.write().unwrap_or_else(|p| p.into_inner());
        map.clear();
        for t in fresh {
            let key = (t.database_id, t.tenant_id, t.name.clone());
            map.insert(key, t);
        }
        Ok(())
    }
}

impl Default for CustomTypeRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
#[path = "registry_tests.rs"]
mod tests;
