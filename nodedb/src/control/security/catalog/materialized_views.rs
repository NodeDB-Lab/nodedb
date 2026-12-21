// SPDX-License-Identifier: BUSL-1.1

//! Materialized view metadata operations for the system catalog.

use super::types::{MATERIALIZED_VIEWS, StoredMaterializedView, SystemCatalog, catalog_err};
use redb::{ReadableDatabase, ReadableTable};

impl SystemCatalog {
    /// Store a materialized view record.
    ///
    /// The key comes from the record, so the row can never land under a
    /// database the record does not name.
    pub fn put_materialized_view(&self, view: &StoredMaterializedView) -> crate::Result<()> {
        let key = view_key(view.database_id, view.tenant_id, &view.name);
        let bytes = zerompk::to_msgpack_vec(view)
            .map_err(|e| catalog_err("serialize materialized view", e))?;
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("write txn", e))?;
        {
            let mut table = write_txn
                .open_table(MATERIALIZED_VIEWS)
                .map_err(|e| catalog_err("open materialized_views", e))?;
            table
                .insert(key.as_str(), bytes.as_slice())
                .map_err(|e| catalog_err("insert materialized_view", e))?;
        }
        write_txn.commit().map_err(|e| catalog_err("commit", e))
    }

    /// Get a materialized view by name, with the calling connection's
    /// buffered transactional DDL merged in — a `CREATE MATERIALIZED VIEW`
    /// this same transaction has buffered but not yet committed resolves
    /// here too.
    pub fn get_materialized_view(
        &self,
        database_id: u64,
        tenant_id: u64,
        name: &str,
    ) -> crate::Result<Option<StoredMaterializedView>> {
        let committed = self.get_committed_materialized_view(database_id, tenant_id, name)?;
        Ok(crate::control::catalog_overlay::resolve_materialized_view(
            database_id,
            tenant_id,
            name,
            committed,
        ))
    }

    /// Committed-only read, bypassing the transaction DDL overlay. The
    /// descriptor stamper reads through this — see
    /// `get_committed_collection` for why.
    pub fn get_committed_materialized_view(
        &self,
        database_id: u64,
        tenant_id: u64,
        name: &str,
    ) -> crate::Result<Option<StoredMaterializedView>> {
        let key = view_key(database_id, tenant_id, name);
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(MATERIALIZED_VIEWS)
            .map_err(|e| catalog_err("open materialized_views", e))?;
        match table.get(key.as_str()) {
            Ok(Some(guard)) => {
                let bytes = guard.value();
                let view: StoredMaterializedView = zerompk::from_msgpack(bytes)
                    .map_err(|e| catalog_err("deserialize materialized view", e))?;
                Ok(Some(view))
            }
            Ok(None) => Ok(None),
            Err(e) => Err(catalog_err("get materialized_view", e)),
        }
    }

    /// Load every materialized view across all databases and tenants. Used by
    /// the startup integrity check and any cross-tenant audit.
    pub fn load_all_materialized_views(&self) -> crate::Result<Vec<StoredMaterializedView>> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(MATERIALIZED_VIEWS)
            .map_err(|e| catalog_err("open materialized_views", e))?;
        let mut views = Vec::new();
        for entry in table.range(..).map_err(|e| catalog_err("range scan", e))? {
            let (_key, val) = entry.map_err(|e| catalog_err("read entry", e))?;
            let view: StoredMaterializedView = zerompk::from_msgpack(val.value())
                .map_err(|e| catalog_err("deser materialized_view", e))?;
            views.push(view);
        }
        Ok(views)
    }

    /// List every materialized view of one tenant in one database.
    ///
    /// The scan is bounded to the tenant's key range, so a node holding many
    /// databases reads only the rows it returns.
    pub fn list_materialized_views(
        &self,
        database_id: u64,
        tenant_id: u64,
    ) -> crate::Result<Vec<StoredMaterializedView>> {
        self.range_materialized_views(
            &format!("{database_id}:{tenant_id}:"),
            &tenant_upper_bound(database_id, tenant_id),
        )
    }

    /// List every materialized view of one database, across every tenant.
    pub fn list_materialized_views_in_database(
        &self,
        database_id: u64,
    ) -> crate::Result<Vec<StoredMaterializedView>> {
        self.range_materialized_views(
            &format!("{database_id}:"),
            &database_upper_bound(database_id),
        )
    }

    /// Delete a materialized view by name.
    pub fn delete_materialized_view(
        &self,
        database_id: u64,
        tenant_id: u64,
        name: &str,
    ) -> crate::Result<()> {
        let key = view_key(database_id, tenant_id, name);
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("write txn", e))?;
        {
            let mut table = write_txn
                .open_table(MATERIALIZED_VIEWS)
                .map_err(|e| catalog_err("open materialized_views", e))?;
            table
                .remove(key.as_str())
                .map_err(|e| catalog_err("delete materialized_view", e))?;
        }
        write_txn.commit().map_err(|e| catalog_err("commit", e))
    }

    /// Decode every row in one key range.
    fn range_materialized_views(
        &self,
        lower: &str,
        upper: &str,
    ) -> crate::Result<Vec<StoredMaterializedView>> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(MATERIALIZED_VIEWS)
            .map_err(|e| catalog_err("open materialized_views", e))?;
        let mut views = Vec::new();
        for entry in table
            .range(lower..upper)
            .map_err(|e| catalog_err("range scan", e))?
        {
            let (_key, val) = entry.map_err(|e| catalog_err("read entry", e))?;
            let view: StoredMaterializedView = zerompk::from_msgpack(val.value())
                .map_err(|e| catalog_err("deser materialized_view", e))?;
            views.push(view);
        }
        Ok(views)
    }
}

fn view_key(database_id: u64, tenant_id: u64, name: &str) -> String {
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
fn tenant_upper_bound(database_id: u64, tenant_id: u64) -> String {
    format!("{database_id}:{tenant_id};")
}

#[cfg(test)]
#[path = "materialized_views_tests.rs"]
mod tests;
