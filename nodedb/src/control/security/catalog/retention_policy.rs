// SPDX-License-Identifier: BUSL-1.1

//! Retention policy metadata operations for the system catalog.

use super::types::{RETENTION_POLICIES, SystemCatalog, catalog_err};
use crate::engine::timeseries::retention_policy::RetentionPolicyDef;
use redb::{ReadableDatabase, ReadableTable};

impl SystemCatalog {
    /// Store a retention policy definition.
    ///
    /// Key format: `(database_id, "{tenant_id}:{policy_name}")`.
    pub fn put_retention_policy(&self, def: &RetentionPolicyDef) -> crate::Result<()> {
        let inner_key = retention_policy_key(def.tenant_id, &def.name);
        let bytes = zerompk::to_msgpack_vec(def)
            .map_err(|e| catalog_err("serialize retention policy", e))?;
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("write txn", e))?;
        {
            let mut table = write_txn
                .open_table(RETENTION_POLICIES)
                .map_err(|e| catalog_err("open retention_policies", e))?;
            table
                .insert((def.database_id, inner_key.as_str()), bytes.as_slice())
                .map_err(|e| catalog_err("insert retention policy", e))?;
        }
        write_txn.commit().map_err(|e| catalog_err("commit", e))
    }

    /// Read a single retention policy by database, tenant, and name.
    pub fn get_retention_policy(
        &self,
        database_id: u64,
        tenant_id: u64,
        name: &str,
    ) -> crate::Result<Option<RetentionPolicyDef>> {
        let inner_key = retention_policy_key(tenant_id, name);
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(RETENTION_POLICIES)
            .map_err(|e| catalog_err("open retention_policies", e))?;
        match table
            .get((database_id, inner_key.as_str()))
            .map_err(|e| catalog_err("get retention policy", e))?
        {
            Some(value) => {
                let def = zerompk::from_msgpack(value.value())
                    .map_err(|e| catalog_err("deser retention policy", e))?;
                Ok(Some(def))
            }
            None => Ok(None),
        }
    }

    /// Delete a retention policy. Returns true if it existed.
    pub fn delete_retention_policy(
        &self,
        database_id: u64,
        tenant_id: u64,
        name: &str,
    ) -> crate::Result<bool> {
        let inner_key = retention_policy_key(tenant_id, name);
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("write txn", e))?;
        let existed;
        {
            let mut table = write_txn
                .open_table(RETENTION_POLICIES)
                .map_err(|e| catalog_err("open retention_policies", e))?;
            existed = table
                .remove((database_id, inner_key.as_str()))
                .map_err(|e| catalog_err("delete retention policy", e))?
                .is_some();
        }
        write_txn.commit().map_err(|e| catalog_err("commit", e))?;
        Ok(existed)
    }

    /// Load every retention policy of one database, across every tenant.
    ///
    /// The compound key leads with `database_id`, so the scan is bounded to
    /// the database's own rows.
    pub fn load_retention_policies_in_database(
        &self,
        database_id: u64,
    ) -> crate::Result<Vec<RetentionPolicyDef>> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(RETENTION_POLICIES)
            .map_err(|e| catalog_err("open retention_policies", e))?;

        let mut policies = Vec::new();
        for entry in table
            .range((database_id, "")..(database_id + 1, ""))
            .map_err(|e| catalog_err("range retention_policies", e))?
        {
            let (_key, value) = entry.map_err(|e| catalog_err("read retention policy", e))?;
            let def: RetentionPolicyDef = zerompk::from_msgpack(value.value())
                .map_err(|e| catalog_err("deser retention policy", e))?;
            policies.push(def);
        }
        Ok(policies)
    }

    /// Load all retention policies (all databases, all tenants). Each
    /// returned def carries its own `database_id`.
    pub fn load_all_retention_policies(&self) -> crate::Result<Vec<RetentionPolicyDef>> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(RETENTION_POLICIES)
            .map_err(|e| catalog_err("open retention_policies", e))?;

        let mut policies = Vec::new();
        let mut range = table
            .range(..)
            .map_err(|e| catalog_err("range retention_policies", e))?;
        for entry in &mut range {
            let (_key, value) = entry.map_err(|e| catalog_err("read retention_policy", e))?;
            let def = zerompk::from_msgpack::<RetentionPolicyDef>(value.value())
                .map_err(|e| catalog_err("deserialize retention_policy", e))?;
            policies.push(def);
        }
        Ok(policies)
    }
}

fn retention_policy_key(tenant_id: u64, name: &str) -> String {
    format!("{tenant_id}:{name}")
}

#[cfg(test)]
#[path = "retention_policy_tests.rs"]
mod tests;
