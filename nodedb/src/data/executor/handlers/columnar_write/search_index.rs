// SPDX-License-Identifier: BUSL-1.1

//! Vector and full-text index write-path maintenance for columnar inserts,
//! restores, and WAL replay.

use nodedb_fts::DocumentText;
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
use nodedb_types::{StorageKey, Surrogate, Value};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::point::apply_put::{
    VectorFieldInsert, field_dimension_mismatch,
};
use crate::data::executor::handlers::transaction::undo::UndoEntry;
use crate::data::executor::handlers::vector_direct_row::VectorIndexKey;
use crate::data::executor::vector_string::floats_from_value;
use crate::engine::sparse::inverted::IndexDocScope;
use crate::types::{DatabaseId, TenantId};

/// Collection scope and schema for columnar search index writes.
#[derive(Clone, Copy)]
pub(in crate::data::executor) struct ColumnarSearchTarget<'a> {
    pub database_id: u64,
    pub tid: u64,
    pub collection: &'a str,
    pub schema: &'a ColumnarSchema,
}

/// One schema-ordered columnar row ready to index into vector and FTS stores.
pub(in crate::data::executor) struct ColumnarSearchRow {
    pub surrogate: Surrogate,
    pub values: Vec<Value>,
    pub sys_from: i64,
}

impl ColumnarSearchRow {
    /// Capture an accepted row for post-ingest search indexing when enabled.
    pub(super) fn push_if_enabled(
        out: &mut Vec<Self>,
        enabled: bool,
        keep_values: bool,
        surrogate: Option<Surrogate>,
        values: &mut Vec<Value>,
        sys_from: i64,
    ) {
        if !enabled {
            return;
        }
        let Some(surrogate) = surrogate else {
            return;
        };
        let row_values = if keep_values {
            values.clone()
        } else {
            std::mem::take(values)
        };
        out.push(Self {
            surrogate,
            values: row_values,
            sys_from,
        });
    }
}

/// Extract a float vector from a schema-coerced columnar cell.
///
/// Coerced `ColumnType::Vector(_)` cells travel as little-endian `f32` bytes on
/// the write path (`ndb_field_to_value`) and as `Value::Array` when read back
/// from memtable or flushed segments.
fn columnar_cell_floats(
    collection: &str,
    col: &ColumnDef,
    value: &Value,
) -> crate::Result<Option<Vec<f32>>> {
    match value {
        Value::Null => Ok(None),
        Value::Bytes(bytes) if matches!(col.column_type, ColumnType::Vector(_)) => {
            if bytes.len() % 4 != 0 {
                return Err(crate::Error::DataException {
                    detail: format!(
                        "{}: column '{}' vector byte length {} is not a multiple of 4",
                        collection,
                        col.name,
                        bytes.len()
                    ),
                });
            }
            let mut floats = Vec::with_capacity(bytes.len() / 4);
            for chunk in bytes.as_chunks::<4>().0 {
                let f = f32::from_le_bytes(*chunk);
                if !f.is_finite() {
                    return Err(crate::Error::DataException {
                        detail: format!(
                            "{}: column '{}' vector contains non-finite value",
                            collection, col.name
                        ),
                    });
                }
                floats.push(f);
            }
            Ok(Some(floats))
        }
        other => floats_from_value(collection, &col.name, other),
    }
}

/// Extract declared FTS `(field, text)` pairs from a schema-ordered row.
fn extract_columnar_fts_text(
    schema: &ColumnarSchema,
    values: &[Value],
    text_fields: &[String],
) -> DocumentText {
    let pairs = schema
        .columns
        .iter()
        .zip(values.iter())
        .filter_map(|(col, val)| {
            if text_fields.binary_search(&col.name).is_err() {
                return None;
            }
            val.as_str().map(|s| (col.name.clone(), s.to_owned()))
        });
    DocumentText::from_fields(pairs)
}

impl CoreLoop {
    /// Validate every registered vector search field across `rows` before mutating storage.
    pub(in crate::data::executor) fn prepare_columnar_search<'a>(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        schema: &ColumnarSchema,
        rows: impl IntoIterator<Item = Option<&'a [Value]>>,
    ) -> crate::Result<()> {
        let vector_fields =
            self.columnar_registered_vector_fields(database_id, tid, collection, schema);
        if vector_fields.is_empty() {
            return Ok(());
        }
        let prepared: Vec<_> = vector_fields
            .into_iter()
            .map(|(params_key, field_name, col_dim)| {
                let store_key = Self::vector_index_key(database_id, tid, collection, &field_name);
                let cell_idx = schema
                    .columns
                    .iter()
                    .enumerate()
                    .find(|(_, c)| c.name == field_name);
                (params_key, store_key, field_name, col_dim, cell_idx)
            })
            .collect();
        let mut batch_dims: Vec<Option<usize>> = vec![None; prepared.len()];
        for row in rows {
            let Some(values) = row else {
                continue;
            };
            for (field_pos, (params_key, store_key, field_name, col_dim, cell_idx)) in
                prepared.iter().enumerate()
            {
                let Some((idx, col)) = *cell_idx else {
                    continue;
                };
                let Some(val) = values.get(idx) else {
                    continue;
                };
                let Some(floats) = columnar_cell_floats(collection, col, val)? else {
                    continue;
                };
                let len = floats.len();
                self.check_vector_width(store_key, field_name, len)?;
                if params_key != store_key {
                    self.check_vector_width(params_key, field_name, len)?;
                }
                if !self.vector_collections.contains_key(store_key) {
                    let config = self.effective_vector_index_config(params_key);
                    crate::data::executor::handlers::vector_settle::check_ivf_dim(&config, len)?;
                }
                if let Some(dim) = *col_dim
                    && len != dim
                {
                    return Err(field_dimension_mismatch(field_name, dim, len));
                }
                if let Some(expected) = batch_dims[field_pos] {
                    if len != expected {
                        return Err(field_dimension_mismatch(field_name, expected, len));
                    }
                } else {
                    batch_dims[field_pos] = Some(len);
                }
            }
        }
        Ok(())
    }

    /// Whether a columnar write needs to maintain any FTS or vector index.
    pub(in crate::data::executor) fn columnar_needs_search_index(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        schema: &ColumnarSchema,
    ) -> bool {
        self.removal_touches_text(database_id, tid, collection)
            || !self
                .columnar_registered_vector_fields(database_id, tid, collection, schema)
                .is_empty()
    }

    /// Return `(params_key, field_name, col_dim)` for every registered vector
    /// index covering `collection`.
    ///
    /// Only fields with an active registration in `vector_params`,
    /// `index_configs`, or `vector_collections` are returned so collections
    /// without `CREATE VECTOR INDEX` never auto-materialize an index.
    pub(in crate::data::executor) fn columnar_registered_vector_fields(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        schema: &ColumnarSchema,
    ) -> Vec<(VectorIndexKey, String, Option<usize>)> {
        let db = DatabaseId::new(database_id);
        let tenant = TenantId::new(tid);
        let prefix = format!("{collection}:");
        let bare_key = (db, tenant, collection.to_string());

        let mut fields: Vec<(VectorIndexKey, String)> = Vec::new();
        let mut push_unique = |params_key: VectorIndexKey, field: String| {
            if !fields.iter().any(|(_, existing)| existing == &field) {
                fields.push((params_key, field));
            }
        };

        for key in self
            .vector_params
            .keys()
            .chain(self.index_configs.keys())
            .chain(self.vector_collections.keys())
        {
            if key.0 == db && key.1 == tenant && key.2.starts_with(&prefix) {
                let field = key.2[prefix.len()..].to_string();
                if !field.is_empty() {
                    push_unique(key.clone(), field);
                }
            }
        }
        if self.vector_params.contains_key(&bare_key)
            || self.index_configs.contains_key(&bare_key)
            || self.vector_collections.contains_key(&bare_key)
        {
            let resolved = self.resolve_engine_vector_field(database_id, tid, collection, "");
            push_unique(bare_key, resolved);
        }

        fields
            .into_iter()
            .map(|(params_key, field)| {
                let col_dim = schema.columns.iter().find_map(|c| {
                    if c.name == field
                        && let ColumnType::Vector(dim) = c.column_type
                    {
                        Some(dim as usize)
                    } else {
                        None
                    }
                });
                (params_key, field, col_dim)
            })
            .collect()
    }

    /// Index one columnar row into every declared FTS field and registered
    /// vector index for `target.collection`.
    pub(in crate::data::executor) fn index_columnar_row_search(
        &mut self,
        target: ColumnarSearchTarget<'_>,
        row: &ColumnarSearchRow,
        mut undo: Option<&mut Vec<UndoEntry>>,
    ) -> crate::Result<()> {
        let surrogate = row.surrogate;
        if surrogate == Surrogate::ZERO {
            return Ok(());
        }
        let ColumnarSearchTarget {
            database_id,
            tid,
            collection,
            schema,
        } = target;

        let vector_fields =
            self.columnar_registered_vector_fields(database_id, tid, collection, schema);
        let mut inserted_keys: Vec<VectorIndexKey> = Vec::new();
        let mut local_undo: Vec<UndoEntry> = Vec::new();
        for (params_key, field_name, col_dim) in &vector_fields {
            match self.index_columnar_vector_field(
                target,
                row,
                params_key,
                field_name,
                *col_dim,
                &mut local_undo,
            ) {
                Ok(Some(store_key)) => inserted_keys.push(store_key),
                Ok(None) => {}
                Err(e) => {
                    if let Some(log) = undo.as_deref_mut() {
                        log.extend(local_undo);
                        return Err(e);
                    }
                    let rollback = self.undo_memory_effects(database_id, tid, local_undo);
                    return Err(
                        crate::data::executor::handlers::transaction::undo::memory::abort_error(
                            e, rollback,
                        ),
                    );
                }
            }
        }

        let text_fields = self
            .declared_text_fields(database_id, tid, collection)
            .to_vec();
        let fts_active = !text_fields.is_empty()
            || self
                .inverted
                .has_open_rebuild(database_id, TenantId::new(tid), collection);
        if fts_active {
            let fts_result: crate::Result<()> = (|| {
                if let Some(log) = undo.as_deref_mut() {
                    log.extend(self.capture_fts_doc_undo(
                        DatabaseId::new(database_id),
                        tid,
                        collection,
                        surrogate,
                        None,
                        None,
                    )?);
                }
                let doc_scope = IndexDocScope {
                    database_id,
                    tid: TenantId::new(tid),
                    collection,
                    surrogate,
                    ordinal: row.sys_from,
                };
                let txn = self.sparse.begin_write()?;
                if text_fields.is_empty() {
                    self.inverted.remove_document_in_txn(&txn, doc_scope)?;
                } else {
                    let doc_text = extract_columnar_fts_text(schema, &row.values, &text_fields);
                    self.inverted
                        .index_document_in_txn(&txn, doc_scope, &doc_text)?;
                }
                txn.commit().map_err(|e| crate::Error::Storage {
                    engine: "inverted".into(),
                    detail: format!("columnar fts commit ({collection}): {e}"),
                })
            })();
            if let Err(e) = fts_result {
                if let Some(log) = undo.as_deref_mut() {
                    log.extend(local_undo);
                    return Err(e);
                }
                let rollback = self.undo_memory_effects(database_id, tid, local_undo);
                return Err(
                    crate::data::executor::handlers::transaction::undo::memory::abort_error(
                        e, rollback,
                    ),
                );
            }
        }

        if let Some(log) = undo {
            log.extend(local_undo);
        }
        if !inserted_keys.is_empty() {
            self.checkpoint_coordinator
                .mark_dirty("vector", inserted_keys.len());
            if !self.recording_redo_undo() {
                for key in &inserted_keys {
                    self.settle_vector_collection(key);
                }
            }
        }
        Ok(())
    }

    /// The vector the schema-ordered `values` hold for one registered field,
    /// or `None` when they hold none. `field_spec` is an entry of
    /// [`Self::columnar_registered_vector_fields`]. The index write and the
    /// transaction stage both read a row's vectors here.
    ///
    /// # Errors
    ///
    /// A cell that is no vector, and a vector whose width differs from the
    /// field's index, its declared `DIM` or its `VECTOR(n)` column.
    pub(in crate::data::executor) fn columnar_vector_cell(
        &self,
        target: ColumnarSearchTarget<'_>,
        values: &[Value],
        (params_key, field_name, col_dim): (&VectorIndexKey, &str, Option<usize>),
    ) -> crate::Result<Option<Vec<f32>>> {
        let ColumnarSearchTarget {
            database_id,
            tid,
            collection,
            schema,
        } = target;
        let cell = schema
            .columns
            .iter()
            .zip(values)
            .find(|(column, _)| column.name == field_name);
        let Some((column, value)) = cell else {
            return Ok(None);
        };
        let Some(floats) = columnar_cell_floats(collection, column, value)? else {
            return Ok(None);
        };
        let store_key = Self::vector_index_key(database_id, tid, collection, field_name);
        self.check_vector_width(&store_key, field_name, floats.len())?;
        if *params_key != store_key {
            self.check_vector_width(params_key, field_name, floats.len())?;
        }
        if let Some(dim) = col_dim
            && floats.len() != dim
        {
            return Err(field_dimension_mismatch(field_name, dim, floats.len()));
        }
        Ok(Some(floats))
    }

    /// Index or clear one registered vector field for `row`, recording undo
    /// entries on `local_undo`.
    fn index_columnar_vector_field(
        &mut self,
        target: ColumnarSearchTarget<'_>,
        row: &ColumnarSearchRow,
        params_key: &VectorIndexKey,
        field_name: &str,
        col_dim: Option<usize>,
        local_undo: &mut Vec<UndoEntry>,
    ) -> crate::Result<Option<VectorIndexKey>> {
        let ColumnarSearchTarget {
            database_id,
            tid,
            collection,
            ..
        } = target;
        let storage_key = StorageKey::for_surrogate(row.surrogate);
        let field_spec = (params_key, field_name, col_dim);
        let Some(floats) = self.columnar_vector_cell(target, &row.values, field_spec)? else {
            if let Some(prior) = self.remove_document_vector_index_field(
                database_id,
                tid,
                collection,
                field_name,
                storage_key,
                row.sys_from,
            ) {
                local_undo.push(prior.into_delete_undo());
            }
            return Ok(None);
        };

        let store_key = Self::vector_index_key(database_id, tid, collection, field_name);
        self.ensure_vector_collection_with_undo(&store_key, params_key, floats.len(), local_undo)?;
        let inserted = self.remove_then_insert_vector_field(
            VectorFieldInsert {
                database_id,
                tid,
                index_key: store_key.clone(),
                collection,
                field_name,
                storage_key,
                floats,
                sys_from: row.sys_from,
            },
            local_undo,
        )?;
        Ok(inserted.then_some(store_key))
    }

    /// Index a batch of columnar rows into vector and FTS indexes.
    pub(in crate::data::executor) fn publish_columnar_search_rows(
        &mut self,
        target: ColumnarSearchTarget<'_>,
        rows: &[ColumnarSearchRow],
        mut undo: Option<&mut Vec<UndoEntry>>,
    ) -> crate::Result<()> {
        for row in rows {
            self.index_columnar_row_search(target, row, undo.as_deref_mut())?;
            // A test fails the batch here, once a row is in its indexes.
            crate::fail_point_err!(
                self.fail_scope,
                "columnar_write::search_row_indexed",
                |detail: String| crate::Error::Internal { detail }
            );
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "search_index_tests.rs"]
mod tests;
