// SPDX-License-Identifier: BUSL-1.1

//! Sparse-vector inverted-index side-effects for `apply_point_put`: maintain
//! declared strict-schema `SparseVector` columns and drop a document's prior
//! sparse entries on delete/update. Mirrors `apply_put/vector.rs`, but sparse
//! vectors are strict-schema-only (there is no schemaless `sparse_params`
//! analog), carry no cross-engine surrogate (the string `doc_id` keys the
//! index directly), and the index `insert_at` ends the document's live
//! version itself — so this file has neither the schemaless arm nor the
//! per-field remove-before-insert dance the dense-vector path needs.

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::undo::UndoEntry;
use crate::engine::document::store::StorageKey;

impl CoreLoop {
    /// Strict-schema `SparseVector` column names declared on `collection`, or
    /// empty when the collection has no strict schema / no sparse columns.
    /// Shared by `apply_point_put_sparse_indexes` (which extracts + parses each
    /// field's literal) and `remove_document_sparse_indexes` (which drops each
    /// field's prior posting entries). Sparse vectors are dimensionless, so —
    /// unlike `strict_vector_fields` — only the field NAME is returned.
    pub(in crate::data::executor) fn strict_sparse_fields(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
    ) -> Vec<String> {
        let config_key = (
            crate::types::DatabaseId::new(database_id),
            crate::types::TenantId::new(tid),
            collection.to_string(),
        );
        self.doc_configs
            .get(&config_key)
            .and_then(|config| {
                if let nodedb_physical::physical_plan::StorageMode::Strict { ref schema } =
                    config.storage_mode
                {
                    let fields: Vec<String> = schema
                        .columns
                        .iter()
                        .filter(|col| {
                            matches!(
                                col.column_type,
                                nodedb_types::columnar::ColumnType::SparseVector
                            )
                        })
                        .map(|col| col.name.clone())
                        .collect();
                    if fields.is_empty() {
                        None
                    } else {
                        Some(fields)
                    }
                } else {
                    None
                }
            })
            .unwrap_or_default()
    }

    /// Sparse inverted-index side-effect: for every declared `SparseVector`
    /// column, extract its string literal from the document body, parse it, and
    /// upsert it into the corresponding `SparseInvertedIndex` keyed by
    /// `storage_key`'s rendered text.
    ///
    /// `storage_key` is the SAME id the delete path
    /// (`remove_document_sparse_indexes`) and the engine handler
    /// (`execute_sparse_insert` / `execute_sparse_search`) key on, so a search
    /// reads back exactly what this write wrote. The upsert ends the
    /// document's live version at `sys_from` and starts the new one there, so
    /// a read at an earlier cut still scores the old one. A column the body
    /// does not carry as a parseable literal ends the document's live version
    /// at `sys_from`, as a delete does: a replaced row never keeps the old
    /// literal searchable.
    ///
    /// No-op (byte-identical to a collection without sparse columns) when
    /// `strict_sparse_fields` is empty.
    ///
    /// Pushes a `SparseDoc` undo entry onto `undo` before each change. The
    /// entry holds the document's prior version in that index and the
    /// index's id counter, or marks the index as created by this write.
    pub(in crate::data::executor) fn apply_point_put_sparse_indexes(
        &mut self,
        put: SparseIndexPut<'_>,
        undo: &mut Vec<UndoEntry>,
    ) {
        let SparseIndexPut {
            database_id,
            tid,
            collection,
            storage_key,
            value,
            sys_from,
        } = put;
        let sparse_fields = self.strict_sparse_fields(database_id, tid, collection);
        if sparse_fields.is_empty() {
            return;
        }

        // Decode from MessagePack (internal format) — not JSON. Matches the
        // `value` `apply_point_put` feeds the dense-vector indexer. A body
        // that is no object carries no literal.
        let obj = match crate::data::executor::doc_format::decode_document_value(value) {
            Ok(nodedb_types::Value::Object(obj)) => obj,
            _ => std::collections::HashMap::new(),
        };

        // Rendered once here — the inverted index is keyed by text.
        let document_id = storage_key.to_string();
        for field in &sparse_fields {
            let literal = match obj.get(field) {
                Some(nodedb_types::Value::String(literal)) => {
                    nodedb_types::SparseVector::parse_literal(literal).ok()
                }
                _ => None,
            };
            let key = Self::sparse_index_key(database_id, tid, collection, field);
            let Some(sv) = literal else {
                self.end_document_sparse_field(&key, &document_id, sys_from, undo);
                continue;
            };
            let (prior, next_id) = match self.sparse_vector_indexes.get(&key) {
                Some(index) => (
                    index.doc_image(&document_id),
                    Some(index.next_internal_id()),
                ),
                None => (None, None),
            };
            undo.push(UndoEntry::SparseDoc {
                key,
                doc_id: document_id.clone(),
                prior,
                next_id,
            });
            self.get_or_create_sparse_index(database_id, tid, collection, field)
                .insert_at(&document_id, &sv, sys_from);
            // Sparse indexes are in-memory with no redb store behind them; the
            // checkpoint that persists them fires only on a dirty mark, exactly
            // as the standalone `execute_sparse_insert` handler flags it.
            self.checkpoint_coordinator.mark_dirty("vector", 1);
        }
    }

    /// End, at `ordinal`, the live version of every sparse-index entry a
    /// document produced. Shared by the PointDelete cascade, the bulk delete
    /// and truncate cascades, and the PointUpdate re-index. Mirrors
    /// `remove_document_vector_indexes`. A read at a cut below `ordinal`
    /// still scores the ended version. No-op when the collection declares no
    /// sparse columns.
    ///
    /// Pushes a `SparseDoc` undo entry onto `undo` for each version it ends,
    /// carrying the version's internal id, postings and start.
    pub(in crate::data::executor) fn remove_document_sparse_indexes(
        &mut self,
        database_id: u64,
        tid: u64,
        collection: &str,
        storage_key: StorageKey,
        ordinal: i64,
        undo: &mut Vec<UndoEntry>,
    ) {
        let sparse_fields = self.strict_sparse_fields(database_id, tid, collection);
        if sparse_fields.is_empty() {
            return;
        }
        // The sparse index keys postings by the rendered storage key.
        let row_key = storage_key.to_string();
        for field in &sparse_fields {
            let key = Self::sparse_index_key(database_id, tid, collection, field);
            self.end_document_sparse_field(&key, &row_key, ordinal, undo);
        }
    }

    /// End the live version of `row_key` in the sparse index `key` at
    /// `ordinal`, with its undo entry. A field with no index or no live
    /// version changes nothing.
    fn end_document_sparse_field(
        &mut self,
        key: &SparseIndexKey,
        row_key: &str,
        ordinal: i64,
        undo: &mut Vec<UndoEntry>,
    ) {
        let Some(index) = self.sparse_vector_indexes.get_mut(key) else {
            return;
        };
        let Some(prior) = index.doc_image(row_key) else {
            return;
        };
        let next_id = index.next_internal_id();
        index.delete_at(row_key, ordinal);
        undo.push(UndoEntry::SparseDoc {
            key: key.clone(),
            doc_id: row_key.to_string(),
            prior: Some(prior),
            next_id: Some(next_id),
        });
        self.checkpoint_coordinator.mark_dirty("vector", 1);
    }
}

/// The key of one sparse inverted index: database, tenant, collection, field.
type SparseIndexKey = (
    nodedb_types::DatabaseId,
    crate::types::TenantId,
    String,
    String,
);

/// Inputs to [`CoreLoop::apply_point_put_sparse_indexes`].
pub(in crate::data::executor) struct SparseIndexPut<'a> {
    pub database_id: u64,
    pub tid: u64,
    pub collection: &'a str,
    /// The row's storage key. Its rendered text keys the index.
    pub storage_key: StorageKey,
    /// The row body as MessagePack.
    pub value: &'a [u8],
    /// The system-time ordinal of the row version the write stores.
    pub sys_from: i64,
}

#[cfg(test)]
#[path = "sparse_tests.rs"]
mod tests;
