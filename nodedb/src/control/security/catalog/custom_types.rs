// SPDX-License-Identifier: BUSL-1.1

//! Custom type metadata operations for the system catalog.
//!
//! Persists `CREATE TYPE` definitions (enum and composite) via the
//! `_system.custom_types` redb table. Key: `"{database_id}:{tenant_id}:{name}"`.
//!
//! The database segment scopes the row. Two databases in one tenant can hold a
//! same-named type, and a shared key makes a column in one resolve against the
//! other's definition.

use redb::{ReadableDatabase, ReadableTable};
use serde::{Deserialize, Serialize};

use super::types::{CUSTOM_TYPES, SystemCatalog, catalog_err};

/// A named field in a composite type.
#[derive(
    Debug, Clone, Serialize, Deserialize, zerompk::ToMessagePack, zerompk::FromMessagePack,
)]
pub struct CompositeField {
    pub name: String,
    pub type_name: String,
}

/// The kind of a custom type.
#[derive(
    Debug, Clone, Serialize, Deserialize, zerompk::ToMessagePack, zerompk::FromMessagePack,
)]
pub enum CustomTypeDef {
    /// `CREATE TYPE <n> AS ENUM ('a', 'b', ...)`
    Enum { labels: Vec<String> },
    /// `CREATE TYPE <n> AS (<f1> <t1>, <f2> <t2>, ...)`
    Composite { fields: Vec<CompositeField> },
}

/// The `oid` a record carries before the catalog assigns one.
///
/// A proposed `CREATE TYPE` record uses this. No node can pick the real value:
/// a concurrent statement on another node reaches the log first as often as
/// not, and two types must never share one OID.
pub const UNASSIGNED_OID: u32 = 0;

/// Persisted custom type record.
#[derive(
    Debug, Clone, Serialize, Deserialize, zerompk::ToMessagePack, zerompk::FromMessagePack,
)]
pub struct StoredCustomType {
    pub database_id: u64,
    pub tenant_id: u64,
    pub name: String,
    pub def: CustomTypeDef,
    /// Stable u32 OID assigned at creation time by
    /// `SystemCatalog::put_custom_type_assigning_oid`. Persisted so the same
    /// OID is always returned to pgwire clients, even after restart.
    ///
    /// A record on its way to that method carries [`UNASSIGNED_OID`], and the
    /// value it carries is ignored. Only a record read back from the catalog
    /// holds the assigned OID.
    pub oid: u32,
    pub created_at: u64,
}

impl SystemCatalog {
    /// Store a custom type verbatim, OID included. Overwrites any existing
    /// type with the same name.
    ///
    /// The key comes from the entry, so the row can never land under a
    /// database the entry does not name.
    ///
    /// Use this only where the OID is already decided, such as restoring a
    /// backup. A `CREATE TYPE` goes through
    /// [`Self::put_custom_type_assigning_oid`], which is the only writer that
    /// keeps two types from sharing one OID.
    pub fn put_custom_type(&self, def: &StoredCustomType) -> crate::Result<()> {
        let key = custom_type_key(def.database_id, def.tenant_id, &def.name);
        let bytes =
            zerompk::to_msgpack_vec(def).map_err(|e| catalog_err("serialize custom type", e))?;
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("write txn", e))?;
        {
            let mut table = write_txn
                .open_table(CUSTOM_TYPES)
                .map_err(|e| catalog_err("open custom_types", e))?;
            table
                .insert(key.as_str(), bytes.as_slice())
                .map_err(|e| catalog_err("insert custom type", e))?;
        }
        write_txn.commit().map_err(|e| catalog_err("commit", e))
    }

    /// Delete a custom type. Returns `true` if it existed.
    pub fn delete_custom_type(
        &self,
        database_id: u64,
        tenant_id: u64,
        name: &str,
    ) -> crate::Result<bool> {
        let key = custom_type_key(database_id, tenant_id, name);
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("write txn", e))?;
        let existed;
        {
            let mut table = write_txn
                .open_table(CUSTOM_TYPES)
                .map_err(|e| catalog_err("open custom_types", e))?;
            existed = table
                .remove(key.as_str())
                .map_err(|e| catalog_err("delete custom type", e))?
                .is_some();
        }
        write_txn.commit().map_err(|e| catalog_err("commit", e))?;
        Ok(existed)
    }

    /// Get a single custom type by database, tenant, and name.
    pub fn get_custom_type(
        &self,
        database_id: u64,
        tenant_id: u64,
        name: &str,
    ) -> crate::Result<Option<StoredCustomType>> {
        let key = custom_type_key(database_id, tenant_id, name);
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(CUSTOM_TYPES)
            .map_err(|e| catalog_err("open custom_types", e))?;
        let opt = table
            .get(key.as_str())
            .map_err(|e| catalog_err("get custom type", e))?;
        opt.map(|v| zerompk::from_msgpack::<StoredCustomType>(v.value()))
            .transpose()
            .map_err(|e| catalog_err("deserialize custom_type", e))
    }

    /// Load every custom type of one tenant in one database.
    ///
    /// The scan is bounded to the tenant's key range, so a node holding many
    /// tenants reads only the rows it returns.
    pub fn load_custom_types_for_tenant(
        &self,
        database_id: u64,
        tenant_id: u64,
    ) -> crate::Result<Vec<StoredCustomType>> {
        let lower = format!("{database_id}:{tenant_id}:");
        let upper = tenant_upper_bound(database_id, tenant_id);
        self.range_custom_types(&lower, &upper)
    }

    /// Load every custom type of one database, across every tenant.
    pub fn load_custom_types_in_database(
        &self,
        database_id: u64,
    ) -> crate::Result<Vec<StoredCustomType>> {
        let lower = format!("{database_id}:");
        let upper = database_upper_bound(database_id);
        self.range_custom_types(&lower, &upper)
    }

    /// Load every custom type across all databases and tenants.
    ///
    /// The registry loads every database on startup, so this stays a full-table
    /// scan.
    pub fn load_all_custom_types(&self) -> crate::Result<Vec<StoredCustomType>> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(CUSTOM_TYPES)
            .map_err(|e| catalog_err("open custom_types", e))?;

        let mut types = Vec::new();
        let mut range = table
            .range(..)
            .map_err(|e| catalog_err("range custom_types", e))?;
        for entry in &mut range {
            let (_key, value) = entry.map_err(|e| catalog_err("read custom_type", e))?;
            let def = zerompk::from_msgpack::<StoredCustomType>(value.value())
                .map_err(|e| catalog_err("deserialize custom_type", e))?;
            types.push(def);
        }
        Ok(types)
    }

    /// Decode every custom type in one key range.
    fn range_custom_types(&self, lower: &str, upper: &str) -> crate::Result<Vec<StoredCustomType>> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(CUSTOM_TYPES)
            .map_err(|e| catalog_err("open custom_types", e))?;

        let mut types = Vec::new();
        for item in table
            .range(lower..upper)
            .map_err(|e| catalog_err("range custom_types", e))?
        {
            let (_, value) = item.map_err(|e| catalog_err("read custom type", e))?;
            let def: StoredCustomType = zerompk::from_msgpack(value.value())
                .map_err(|e| catalog_err("deserialize custom type", e))?;
            types.push(def);
        }
        Ok(types)
    }
}

pub(super) fn custom_type_key(database_id: u64, tenant_id: u64, name: &str) -> String {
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
/// immediately past every type of the tenant.
fn tenant_upper_bound(database_id: u64, tenant_id: u64) -> String {
    format!("{database_id}:{tenant_id};")
}

#[cfg(test)]
#[path = "custom_types_tests.rs"]
mod tests;
