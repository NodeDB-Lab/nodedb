// SPDX-License-Identifier: BUSL-1.1

//! Column statistics for query optimizer (ANALYZE).

use super::types::{COLUMN_STATS, SystemCatalog, catalog_err};
use redb::{ReadableDatabase, ReadableTable};

/// Per-column statistics collected by ANALYZE.
///
/// Stored in redb under `_system.column_stats` with key
/// `"{database_id}:{tenant_id}:{collection}:{column}"`.
/// Used by DataFusion's cost-based optimizer for cardinality estimation.
#[derive(Debug, Clone, zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub struct StoredColumnStats {
    pub database_id: u64,
    pub tenant_id: u64,
    pub collection: String,
    pub column: String,
    /// Total number of rows in the collection at ANALYZE time.
    pub row_count: u64,
    /// Number of null values.
    pub null_count: u64,
    /// Number of distinct values (estimated via HLL or exact for small sets).
    pub distinct_count: u64,
    /// Minimum value as string (for display and text-based comparison).
    pub min_value: Option<String>,
    /// Maximum value as string.
    pub max_value: Option<String>,
    /// Average value length in bytes (for variable-length types).
    pub avg_value_len: Option<u32>,
    /// Timestamp of last ANALYZE (epoch millis).
    pub analyzed_at: u64,
}

impl SystemCatalog {
    /// Store one column's statistics.
    pub fn put_column_stats(&self, stats: &StoredColumnStats) -> crate::Result<()> {
        self.put_column_stats_batch(std::slice::from_ref(stats))
    }

    /// Store every row in one transaction.
    ///
    /// ANALYZE writes a collection's columns through this call, so a planner
    /// reads either all of them or none. A partial set costs a query against
    /// a subset while reporting a whole collection.
    pub fn put_column_stats_batch(&self, stats: &[StoredColumnStats]) -> crate::Result<()> {
        if stats.is_empty() {
            return Ok(());
        }
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("write txn", e))?;
        {
            let mut table = write_txn
                .open_table(COLUMN_STATS)
                .map_err(|e| catalog_err("open column_stats", e))?;
            for row in stats {
                let key = stats_key(row.database_id, row.tenant_id, &row.collection, &row.column);
                let bytes = zerompk::to_msgpack_vec(row)
                    .map_err(|e| catalog_err("serialize column_stats", e))?;
                table
                    .insert(key.as_str(), bytes.as_slice())
                    .map_err(|e| catalog_err("insert column_stats", e))?;
            }
        }
        write_txn.commit().map_err(|e| catalog_err("commit", e))
    }

    /// Load every column statistics row of one database, across tenants.
    ///
    /// The scan is bounded to the database's key range.
    pub fn load_column_stats_in_database(
        &self,
        database_id: u64,
    ) -> crate::Result<Vec<StoredColumnStats>> {
        let prefix = format!("{database_id}:");
        let upper = database_upper_bound(database_id);
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(COLUMN_STATS)
            .map_err(|e| catalog_err("open column_stats", e))?;

        let mut stats = Vec::new();
        for row in table
            .range(prefix.as_str()..upper.as_str())
            .map_err(|e| catalog_err("range column_stats", e))?
        {
            let (_, value) = row.map_err(|e| catalog_err("scan column_stats", e))?;
            let decoded: StoredColumnStats = zerompk::from_msgpack(value.value())
                .map_err(|e| catalog_err("deser column_stats", e))?;
            stats.push(decoded);
        }
        Ok(stats)
    }

    /// Load all column statistics for one collection in one database.
    pub fn load_column_stats(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
    ) -> crate::Result<Vec<StoredColumnStats>> {
        let prefix = format!("{database_id}:{tenant_id}:{collection}:");
        let upper = prefix_upper_bound(database_id, tenant_id, collection);
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(COLUMN_STATS)
            .map_err(|e| catalog_err("open column_stats", e))?;

        let mut stats = Vec::new();
        let range = table
            .range(prefix.as_str()..upper.as_str())
            .map_err(|e| catalog_err("range column_stats", e))?;
        for row in range {
            let (key, value) = row.map_err(|e| catalog_err("scan column_stats", e))?;
            match zerompk::from_msgpack::<StoredColumnStats>(value.value()) {
                Ok(decoded) if decoded.collection == collection => stats.push(decoded),
                Ok(_) => {}
                Err(e) => tracing::warn!(
                    key = key.value(),
                    error = %e,
                    "skipping undecodable column_stats row"
                ),
            }
        }
        Ok(stats)
    }
}

impl SystemCatalog {
    /// Remove every statistics row of one collection. Returns how many went.
    pub fn delete_column_stats_for_collection(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
    ) -> crate::Result<usize> {
        let prefix = format!("{database_id}:{tenant_id}:{collection}:");
        let upper = prefix_upper_bound(database_id, tenant_id, collection);
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("write txn", e))?;
        let removed = {
            let mut table = write_txn
                .open_table(COLUMN_STATS)
                .map_err(|e| catalog_err("open column_stats", e))?;
            // A collection name can hold ':', so the range only yields
            // candidates: the stored collection must match exactly.
            let mut keys = Vec::new();
            for row in table
                .range(prefix.as_str()..upper.as_str())
                .map_err(|e| catalog_err("range column_stats", e))?
            {
                let (key, value) = row.map_err(|e| catalog_err("scan column_stats", e))?;
                let decoded: StoredColumnStats = zerompk::from_msgpack(value.value())
                    .map_err(|e| catalog_err("deser column_stats", e))?;
                if decoded.collection == collection {
                    keys.push(key.value().to_string());
                }
            }
            for key in &keys {
                table
                    .remove(key.as_str())
                    .map_err(|e| catalog_err("remove column_stats", e))?;
            }
            keys.len()
        };
        write_txn.commit().map_err(|e| catalog_err("commit", e))?;
        Ok(removed)
    }
}

fn stats_key(database_id: u64, tenant_id: u64, collection: &str, column: &str) -> String {
    format!("{database_id}:{tenant_id}:{collection}:{column}")
}

/// Exclusive upper bound for one database's key prefix.
///
/// The prefix ends with `:`. The next byte after `:` is `;`, so this key sorts
/// immediately past every tenant of the database.
fn database_upper_bound(database_id: u64) -> String {
    format!("{database_id};")
}

/// Exclusive upper bound for one collection's key prefix.
///
/// The prefix ends with `:`. The next byte after `:` is `;`, so this key
/// sorts immediately past every column of the collection.
fn prefix_upper_bound(database_id: u64, tenant_id: u64, collection: &str) -> String {
    format!("{database_id}:{tenant_id}:{collection};")
}

#[cfg(test)]
#[path = "column_stats_tests.rs"]
mod tests;
