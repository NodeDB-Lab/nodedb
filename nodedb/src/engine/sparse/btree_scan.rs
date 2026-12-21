// SPDX-License-Identifier: BUSL-1.1

//! Current-state scans over the versioned document and index tables.
//!
//! Every scan yields one row per document: its current version. Rows whose
//! current version is a tombstone or an erasure are skipped. Superseded
//! versions are skipped by key and never decoded.

use std::ops::ControlFlow;

use nodedb_types::StorageKey;
use redb::ReadableDatabase;
use tracing::debug;

use super::btree::{SparseEngine, redb_err};
use super::btree_versioned::doc::DOCUMENTS_VERSIONED;
use super::btree_versioned::index::INDEXES_VERSIONED;
use super::btree_versioned::index_visible::{EntryRange, for_each_visible_entry};
use super::btree_versioned::key::{coll_prefix, coll_prefix_end, tenant_prefix, tenant_prefix_end};
use super::btree_versioned::visible::{ScanRange, for_each_visible};

/// One value of an indexed field with the current rows filed under it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexGroup {
    /// The index key text. A decimal files under its normalized text, so
    /// `1.5` and `1.50` are one group.
    pub value: String,
    pub count: usize,
    /// The first row the scan met in the group. A caller renders the group
    /// from this row's stored value, so a decimal keeps its scale.
    pub sample: StorageKey,
}

/// Count `doc_id` into the group of `value`.
fn add_to_group(
    groups: &mut std::collections::BTreeMap<String, IndexGroup>,
    value: &str,
    doc_id: StorageKey,
) {
    groups
        .entry(value.to_string())
        .or_insert_with(|| IndexGroup {
            value: value.to_string(),
            count: 0,
            sample: doc_id,
        })
        .count += 1;
}

impl SparseEngine {
    /// Visit the current version of every document of `collection`, in
    /// doc-id order, until `visit` breaks.
    pub(in crate::engine::sparse) fn for_each_current_document(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        mut visit: impl FnMut(&StorageKey, &[u8]) -> crate::Result<ControlFlow<()>>,
    ) -> crate::Result<()> {
        let lo = coll_prefix(database_id, tenant_id, collection);
        let hi = coll_prefix_end(database_id, tenant_id, collection);
        let read_txn = self.db.begin_read().map_err(|e| redb_err("read txn", e))?;
        let table = read_txn
            .open_table(DOCUMENTS_VERSIONED)
            .map_err(|e| redb_err("open table", e))?;
        for_each_visible(
            &table,
            ScanRange {
                coll: collection,
                prefix: &lo,
                start: &lo,
                end: &hi,
            },
            None,
            &super::scan_stop::never_stop,
            |row| visit(&row.doc_id, row.value.body),
        )
    }

    /// The current version of every document in a collection, up to
    /// `limit` rows, as `(document_id, body)` pairs.
    pub fn scan_documents(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        limit: usize,
    ) -> crate::Result<Vec<(StorageKey, Vec<u8>)>> {
        let mut results = Vec::with_capacity(limit.min(256));
        if limit == 0 {
            return Ok(results);
        }
        self.for_each_current_document(database_id, tenant_id, collection, |doc_id, body| {
            results.push((*doc_id, body.to_vec()));
            Ok(if results.len() >= limit {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            })
        })?;
        debug!(collection, count = results.len(), "document scan");
        Ok(results)
    }

    /// Streaming [`Self::scan_documents`]: yields each `(document_id, body)`
    /// row to `f` as it is read, holding the read transaction open across
    /// calls. Peak memory is one row. An `Err` from `f` ends the scan and is
    /// returned.
    pub fn scan_documents_for_each<F>(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        limit: usize,
        mut f: F,
    ) -> crate::Result<()>
    where
        F: FnMut(&StorageKey, &[u8]) -> crate::Result<()>,
    {
        let mut count = 0usize;
        if limit == 0 {
            return Ok(());
        }
        self.for_each_current_document(database_id, tenant_id, collection, |doc_id, body| {
            f(doc_id, body)?;
            count += 1;
            Ok(if count >= limit {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            })
        })?;
        debug!(collection, count, "streaming document scan");
        Ok(())
    }

    /// Count current index entries of `field` by value. Backs index-only
    /// `GROUP BY field` + `COUNT(*)`: no document is read.
    pub fn scan_index_groups(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        field: &str,
    ) -> crate::Result<Vec<IndexGroup>> {
        // A value holding `:` can sort between the entries of a shorter
        // value, so equal values are not always adjacent: count by value.
        let mut groups = std::collections::BTreeMap::new();
        self.for_each_current_index_entry(
            database_id,
            tenant_id,
            collection,
            field,
            |value, doc_id| add_to_group(&mut groups, value, doc_id),
        )?;
        let result: Vec<IndexGroup> = groups.into_values().collect();
        debug!(collection, field, groups = result.len(), "index group scan");
        Ok(result)
    }

    /// [`Self::scan_index_groups`] counting only entries whose document is
    /// in `doc_ids`, sorted by count descending. A facet query evaluates its
    /// WHERE predicate once into `doc_ids` and counts every facet field
    /// against it.
    pub fn scan_index_groups_filtered(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        field: &str,
        doc_ids: &std::collections::HashSet<StorageKey>,
    ) -> crate::Result<Vec<IndexGroup>> {
        let mut groups = std::collections::BTreeMap::new();
        self.for_each_current_index_entry(
            database_id,
            tenant_id,
            collection,
            field,
            |value, doc_id| {
                if doc_ids.contains(&doc_id) {
                    add_to_group(&mut groups, value, doc_id);
                }
            },
        )?;
        let mut result: Vec<IndexGroup> = groups.into_values().collect();
        result.sort_by_key(|group| std::cmp::Reverse(group.count));
        debug!(
            collection,
            field,
            groups = result.len(),
            "filtered index group scan"
        );
        Ok(result)
    }

    /// Visit every current `(value, doc_id)` entry of `field`, in value
    /// order.
    fn for_each_current_index_entry(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        field: &str,
        mut visit: impl FnMut(&str, StorageKey),
    ) -> crate::Result<()> {
        let field_prefix = format!("{database_id}:{tenant_id}:{collection}:{field}:");
        let hi = format!("{database_id}:{tenant_id}:{collection}:{field};");
        let read_txn = self.db.begin_read().map_err(|e| redb_err("read txn", e))?;
        let table = read_txn
            .open_table(INDEXES_VERSIONED)
            .map_err(|e| redb_err("open table", e))?;
        for_each_visible_entry(
            &table,
            EntryRange {
                coll: collection,
                prefix: &field_prefix,
                start: &field_prefix,
                end: &hi,
            },
            None,
            |value, doc_id| {
                visit(value, doc_id);
                Ok(ControlFlow::Continue(()))
            },
        )
    }

    /// Every row of `table_def` keyed under `(database_id, tenant_id)`, as
    /// raw `(key, value)` pairs.
    pub(in crate::engine::sparse) fn scan_table_for_tenant(
        &self,
        table_def: redb::TableDefinition<&str, &[u8]>,
        database_id: u64,
        tenant_id: u64,
        label: &str,
    ) -> crate::Result<Vec<(String, Vec<u8>)>> {
        use redb::ReadableTable;
        let lo = tenant_prefix(database_id, tenant_id);
        let hi = tenant_prefix_end(database_id, tenant_id);

        let read_txn = self.db.begin_read().map_err(|e| redb_err("read txn", e))?;
        let table = read_txn
            .open_table(table_def)
            .map_err(|e| redb_err("open table", e))?;

        let range = table
            .range(lo.as_str()..hi.as_str())
            .map_err(|e| redb_err(label, e))?;

        let mut results = Vec::new();
        for entry in range {
            let entry = entry.map_err(|e| redb_err("entry", e))?;
            results.push((entry.0.value().to_string(), entry.1.value().to_vec()));
        }
        Ok(results)
    }
}

#[cfg(test)]
#[path = "btree_scan_tests.rs"]
mod tests;
