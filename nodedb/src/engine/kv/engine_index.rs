// SPDX-License-Identifier: BUSL-1.1

//! Secondary index management for the KV engine.
//!
//! Implements register, drop, lookup, and stats methods on [`super::engine::KvEngine`].

use super::engine::KvEngine;
use super::engine_helpers::{extract_field_values_from_msgpack, table_key};
use super::index::IndexCoverage;

/// Parameters for [`KvEngine::register_index`].
#[derive(Debug, Clone, Copy)]
pub struct RegisterIndexParams<'a> {
    pub database_id: u64,
    pub tenant_id: u64,
    pub collection: &'a str,
    pub field: &'a str,
    pub field_position: usize,
    pub backfill: bool,
    pub now_ms: u64,
}

impl KvEngine {
    /// Register a secondary index on a field for a collection.
    ///
    /// If `backfill` is true, scans all existing entries and populates the index.
    /// Returns the number of entries backfilled (0 if index already existed).
    ///
    /// `backfill=false` over a collection that already holds rows gives a
    /// `SinceRegistration` index: it lacks those rows, so no equality probes
    /// it and a `WHERE field = x` reads the whole collection. Registered
    /// before the first row, or with backfill, the index is `Complete` and
    /// answers every equality, a miss included.
    ///
    /// **Note**: backfill scans all entries synchronously.
    pub fn register_index(
        &mut self,
        params: RegisterIndexParams<'_>,
    ) -> Result<usize, super::engine::KvIdentityConflict> {
        let RegisterIndexParams {
            database_id,
            tenant_id,
            collection,
            field,
            field_position,
            backfill,
            now_ms,
        } = params;
        let tkey = table_key(database_id, tenant_id, collection);

        // Name the collection even though no row has been written to it yet.
        // `CREATE INDEX` before the first `INSERT` is ordinary usage, and the
        // reverse maps are how the checkpoint writer recovers a collection's
        // identity from its hashed table key — an unnamed collection cannot be
        // given a checkpoint file, so its registration would be dropped from the
        // checkpoint while the WAL record carrying it was truncated away.
        self.register_table_identity(tkey, database_id, tenant_id, collection)?;

        // Every stored row counts, an expired one awaiting its reap included:
        // a `PERSIST` can still bring it back.
        let collection_rows = self.tables.get(&tkey).map_or(0, |table| table.len());
        let coverage = IndexCoverage::of_registration(backfill, collection_rows);
        let idx_set = self.indexes.entry(tkey).or_default();

        if !idx_set.add_index(field, field_position, coverage) {
            return Ok(0); // Already indexed.
        }

        if !backfill {
            return Ok(0);
        }

        // Backfill: collect entries first, then update indexes.
        // `idx_set` borrows `self.indexes` only, so `self.tables` stays readable.
        let entries_to_backfill: Vec<(Vec<u8>, Vec<u8>)> = match self.tables.get(&tkey) {
            Some(table) => {
                let mut all = Vec::new();
                let mut cursor = 0;
                loop {
                    let (entries, next) = table.scan(cursor, 1000, now_ms, None);
                    if entries.is_empty() {
                        break;
                    }
                    all.extend(entries.into_iter().map(|(k, v)| (k.to_vec(), v.to_vec())));
                    if next == 0 {
                        break;
                    }
                    cursor = next;
                }
                all
            }
            None => return Ok(0),
        };

        let mut backfilled = 0;
        for (key, value) in &entries_to_backfill {
            let field_values = extract_field_values_from_msgpack(value, field);
            for fv in &field_values {
                let fv_pairs: Vec<(&str, &[u8])> = vec![(field, fv.as_slice())];
                idx_set.on_put(key, &fv_pairs, None);
                backfilled += 1;
            }
        }

        Ok(backfilled)
    }

    /// Remove a secondary index on a field.
    ///
    /// Returns the number of index entries that were dropped.
    pub fn drop_index(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        field: &str,
    ) -> usize {
        let tkey = table_key(database_id, tenant_id, collection);
        if !self.table_identity_matches(tkey, database_id, tenant_id, collection) {
            return 0;
        }
        let idx_set = match self.indexes.get_mut(&tkey) {
            Some(s) => s,
            None => return 0,
        };

        match idx_set.remove_index(field) {
            Some(removed) => removed.entry_count(),
            None => 0,
        }
    }

    /// The primary keys a secondary index files under `value`'s key. On a
    /// `Complete` index that is every row a WHERE `field = value` accepts; a
    /// `SinceRegistration` index lacks the rows written before it. A key can
    /// also hold a value the equality refuses (`'1.0'` beside `'1'`), so a
    /// caller that needs exact rows checks each one.
    ///
    /// Returns empty if the field is not indexed, or `value` equals nothing.
    pub fn index_lookup_eq(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        field: &str,
        value: &nodedb_types::Value,
    ) -> Vec<Vec<u8>> {
        let tkey = table_key(database_id, tenant_id, collection);
        if !self.table_identity_matches(tkey, database_id, tenant_id, collection) {
            return Vec::new();
        }
        let Some(probe) = super::index::kv_probe_key(value) else {
            return Vec::new();
        };
        self.indexes
            .get(&tkey)
            .map(|idx| {
                idx.lookup_eq(field, &probe)
                    .into_iter()
                    .map(|k| k.to_vec())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Check if a collection has any secondary indexes.
    pub fn has_indexes(&self, database_id: u64, tenant_id: u64, collection: &str) -> bool {
        let tkey = table_key(database_id, tenant_id, collection);
        self.table_identity_matches(tkey, database_id, tenant_id, collection)
            && self.indexes.get(&tkey).is_some_and(|s| !s.is_empty())
    }

    /// Get the write amplification ratio for a collection.
    pub fn write_amp_ratio(&self, database_id: u64, tenant_id: u64, collection: &str) -> f64 {
        let tkey = table_key(database_id, tenant_id, collection);
        if !self.table_identity_matches(tkey, database_id, tenant_id, collection) {
            return 0.0;
        }
        self.indexes
            .get(&tkey)
            .map(|s| s.write_amp_ratio())
            .unwrap_or(0.0)
    }

    /// Get the number of secondary indexes for a collection.
    pub fn index_count(&self, database_id: u64, tenant_id: u64, collection: &str) -> usize {
        let tkey = table_key(database_id, tenant_id, collection);
        if !self.table_identity_matches(tkey, database_id, tenant_id, collection) {
            return 0;
        }
        self.indexes
            .get(&tkey)
            .map(|s| s.index_count())
            .unwrap_or(0)
    }
}

#[cfg(test)]
#[path = "engine_index_tests.rs"]
mod tests;
