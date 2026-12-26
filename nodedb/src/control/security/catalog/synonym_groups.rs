// SPDX-License-Identifier: BUSL-1.1

//! Synonym group metadata operations for the system catalog.
//!
//! `_system.synonym_groups` keys on `"{database_id}:{tenant_id}:{name}"`.
//!
//! The database segment scopes the row. The Data Plane FTS backend already
//! stores a group per database, so a tenant-only key lets one catalog row
//! stand for groups that live in two databases.

use redb::{ReadableDatabase, ReadableTable};
use serde::{Deserialize, Serialize};

use super::types::{SYNONYM_GROUPS, SystemCatalog, catalog_err};

/// Persisted synonym group definition.
#[derive(
    Debug, Clone, Serialize, Deserialize, zerompk::ToMessagePack, zerompk::FromMessagePack,
)]
pub struct StoredSynonymGroup {
    pub database_id: u64,
    pub tenant_id: u64,
    pub name: String,
    pub terms: Vec<String>,
    pub created_at: u64,
    /// Stamped at propose time on every put; fences a replayed delete to
    /// the incarnation it targeted.
    #[serde(default)]
    pub modification_hlc: nodedb_types::Hlc,
}

impl SystemCatalog {
    /// Store a synonym group. Overwrites any existing group with the same name.
    ///
    /// The key comes from the entry, so the row can never land under a
    /// database the entry does not name.
    pub fn put_synonym_group(&self, def: &StoredSynonymGroup) -> crate::Result<()> {
        let key = synonym_group_key(def.database_id, def.tenant_id, &def.name);
        let bytes =
            zerompk::to_msgpack_vec(def).map_err(|e| catalog_err("serialize synonym group", e))?;
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("write txn", e))?;
        {
            let mut table = write_txn
                .open_table(SYNONYM_GROUPS)
                .map_err(|e| catalog_err("open synonym_groups", e))?;
            table
                .insert(key.as_str(), bytes.as_slice())
                .map_err(|e| catalog_err("insert synonym group", e))?;
        }
        write_txn.commit().map_err(|e| catalog_err("commit", e))
    }

    /// Get a synonym group by database, tenant, and name.
    pub fn get_synonym_group(
        &self,
        database_id: u64,
        tenant_id: u64,
        name: &str,
    ) -> crate::Result<Option<StoredSynonymGroup>> {
        let key = synonym_group_key(database_id, tenant_id, name);
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(SYNONYM_GROUPS)
            .map_err(|e| catalog_err("open synonym_groups", e))?;
        let opt = table
            .get(key.as_str())
            .map_err(|e| catalog_err("get synonym group", e))?;
        opt.map(|v| {
            zerompk::from_msgpack::<StoredSynonymGroup>(v.value())
                .map_err(|e| catalog_err("deserialize synonym group", e))
        })
        .transpose()
    }

    /// Delete a synonym group. Returns `true` if it existed.
    pub fn delete_synonym_group(
        &self,
        database_id: u64,
        tenant_id: u64,
        name: &str,
    ) -> crate::Result<bool> {
        let key = synonym_group_key(database_id, tenant_id, name);
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("write txn", e))?;
        let existed;
        {
            let mut table = write_txn
                .open_table(SYNONYM_GROUPS)
                .map_err(|e| catalog_err("open synonym_groups", e))?;
            existed = table
                .remove(key.as_str())
                .map_err(|e| catalog_err("delete synonym group", e))?
                .is_some();
        }
        write_txn.commit().map_err(|e| catalog_err("commit", e))?;
        Ok(existed)
    }

    /// Load every synonym group of one tenant in one database.
    ///
    /// The scan is bounded to the tenant's key range, so a node holding many
    /// tenants reads only the rows it returns.
    pub fn load_synonym_groups_for_tenant(
        &self,
        database_id: u64,
        tenant_id: u64,
    ) -> crate::Result<Vec<StoredSynonymGroup>> {
        let lower = format!("{database_id}:{tenant_id}:");
        let upper = tenant_upper_bound(database_id, tenant_id);
        self.range_synonym_groups(&lower, &upper)
    }

    /// Load every synonym group of one database, across every tenant.
    pub fn load_synonym_groups_in_database(
        &self,
        database_id: u64,
    ) -> crate::Result<Vec<StoredSynonymGroup>> {
        let lower = format!("{database_id}:");
        let upper = database_upper_bound(database_id);
        self.range_synonym_groups(&lower, &upper)
    }

    /// Load every synonym group across all databases and tenants.
    ///
    /// The registry loads every database on startup, so this stays a full-table
    /// scan.
    pub fn load_all_synonym_groups(&self) -> crate::Result<Vec<StoredSynonymGroup>> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(SYNONYM_GROUPS)
            .map_err(|e| catalog_err("open synonym_groups", e))?;

        let mut groups = Vec::new();
        let mut range = table
            .range(..)
            .map_err(|e| catalog_err("range synonym_groups", e))?;
        for entry in &mut range {
            let (_key, value) = entry.map_err(|e| catalog_err("read synonym group", e))?;
            let def = zerompk::from_msgpack::<StoredSynonymGroup>(value.value())
                .map_err(|e| catalog_err("deserialize synonym group", e))?;
            groups.push(def);
        }
        Ok(groups)
    }

    /// Decode every synonym group in one key range.
    fn range_synonym_groups(
        &self,
        lower: &str,
        upper: &str,
    ) -> crate::Result<Vec<StoredSynonymGroup>> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(SYNONYM_GROUPS)
            .map_err(|e| catalog_err("open synonym_groups", e))?;

        let mut groups = Vec::new();
        for item in table
            .range(lower..upper)
            .map_err(|e| catalog_err("range synonym_groups", e))?
        {
            let (_, value) = item.map_err(|e| catalog_err("read synonym group", e))?;
            let def: StoredSynonymGroup = zerompk::from_msgpack(value.value())
                .map_err(|e| catalog_err("deserialize synonym group", e))?;
            groups.push(def);
        }
        Ok(groups)
    }
}

fn synonym_group_key(database_id: u64, tenant_id: u64, name: &str) -> String {
    format!("{database_id}:{tenant_id}:{name}")
}

/// Exclusive upper bound for one database's key prefix.
///
/// The prefix ends with `:`. The next byte after `:` is `;`, so this key sorts
/// immediately past every tenant of the database.
fn database_upper_bound(database_id: u64) -> String {
    format!("{database_id};")
}

/// Exclusive upper bound for one tenant's key prefix.
///
/// The prefix ends with `:`. The next byte after `:` is `;`, so this key sorts
/// immediately past every group of the tenant.
fn tenant_upper_bound(database_id: u64, tenant_id: u64) -> String {
    format!("{database_id}:{tenant_id};")
}

#[cfg(test)]
#[path = "synonym_groups_tests.rs"]
mod tests;
