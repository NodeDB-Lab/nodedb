// SPDX-License-Identifier: BUSL-1.1

//! Vector index backfill helpers shared by Columnar/KV and Sparse/Document
//! (schemaless and strict) collections during live `CREATE VECTOR INDEX`,
//! `post_apply`, and boot recovery.

use std::ops::ControlFlow;

use nodedb_types::{Surrogate, Value};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::doc_format::decode_document_value;
use crate::data::executor::handlers::point::apply_put::{
    VectorFieldInsert, field_dimension_mismatch,
};
use crate::data::executor::handlers::vector_direct_row::VectorIndexKey;
use crate::data::executor::scan_normalize::sparse_body_to_msgpack;
use crate::data::executor::sparse_body_format::SparseBodyFormat;
use crate::data::executor::vector_string::floats_from_value;
use crate::engine::document::store::StorageKey;
use crate::engine::vector::index_config::IndexConfig;

use super::vector_settle::{check_ivf_dim, vector_index_config_for};

/// One validated document vector ready for backfill insertion into `store_key`.
pub(in crate::data::executor) struct ValidatedBackfillVector {
    pub surrogate: Surrogate,
    pub sys_from: i64,
    pub floats: Vec<f32>,
}

/// Target keys and configuration for one vector backfill operation.
pub(in crate::data::executor) struct VectorBackfillTarget<'a> {
    pub database_id: u64,
    pub tid: u64,
    pub collection: &'a str,
    pub effective_field: &'a str,
    pub config_key: &'a VectorIndexKey,
    pub store_key: &'a VectorIndexKey,
    pub config: &'a IndexConfig,
    pub declared_dim: usize,
    pub replace_implicit_store: bool,
    pub skip_invalid: bool,
}

impl CoreLoop {
    /// Collect normalized current rows `(surrogate, sys_from, msgpack_map)` from
    /// a sparse/document collection without mutating vector state.
    pub(in crate::data::executor) fn collect_sparse_backfill_rows(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        body_format: &SparseBodyFormat,
    ) -> crate::Result<Vec<(Surrogate, i64, Vec<u8>)>> {
        let mut raw_docs: Vec<(StorageKey, Vec<u8>)> = Vec::new();
        self.for_each_current_row(database_id, tid, collection, |doc_id, raw| {
            let normalized = sparse_body_to_msgpack(raw, body_format.as_format_ref())?;
            raw_docs.push((*doc_id, normalized.into_owned()));
            Ok(ControlFlow::Continue(()))
        })?;
        let mut rows = Vec::with_capacity(raw_docs.len());
        for (storage_key, normalized) in raw_docs {
            let Some((sys_from, _)) = self.sparse.versioned_get_current_with_sys_from(
                database_id,
                tid,
                collection,
                &storage_key,
            )?
            else {
                continue;
            };
            rows.push((storage_key.surrogate(), sys_from, normalized));
        }
        Ok(rows)
    }

    /// Validate `(surrogate, sys_from, msgpack_map)` rows against `target`
    /// width and IVF constraints before mutating any in-memory maps.
    pub(in crate::data::executor) fn prepare_backfill_vectors(
        &self,
        target: &VectorBackfillTarget<'_>,
        rows: Vec<(Surrogate, i64, Vec<u8>)>,
    ) -> crate::Result<Vec<ValidatedBackfillVector>> {
        let existing_dim = if target.replace_implicit_store {
            None
        } else {
            self.vector_collections
                .get(target.store_key)
                .map(|c| c.dim())
        };
        let mut expected_dim = (target.declared_dim > 0)
            .then_some(target.declared_dim)
            .or(existing_dim);
        let mut prepared = Vec::new();

        for (surrogate, sys_from, body) in rows {
            let Ok(Value::Object(obj)) = decode_document_value(&body) else {
                continue;
            };
            let Some(raw_val) = obj.get(target.effective_field) else {
                continue;
            };
            let floats = match floats_from_value(target.collection, target.effective_field, raw_val)
            {
                Ok(Some(f)) => f,
                Ok(None) => continue,
                Err(e @ crate::Error::DataException { .. }) if target.skip_invalid => {
                    tracing::warn!(
                        core = self.core_id,
                        collection = %target.collection,
                        field = %target.effective_field,
                        error = %e,
                        "vector backfill skipped invalid row"
                    );
                    continue;
                }
                Err(e) => return Err(e),
            };
            if let Some(expected) = expected_dim {
                if floats.len() != expected {
                    let err =
                        field_dimension_mismatch(target.effective_field, expected, floats.len());
                    if target.skip_invalid {
                        tracing::warn!(
                            core = self.core_id,
                            collection = %target.collection,
                            field = %target.effective_field,
                            error = %err,
                            "vector backfill skipped mismatched row"
                        );
                        continue;
                    }
                    return Err(err);
                }
            } else {
                expected_dim = Some(floats.len());
            }
            if let Err(e) = check_ivf_dim(target.config, floats.len()) {
                if target.skip_invalid {
                    tracing::warn!(
                        core = self.core_id,
                        collection = %target.collection,
                        field = %target.effective_field,
                        error = %e,
                        "vector backfill skipped ivf-incompatible row"
                    );
                    continue;
                }
                return Err(e);
            }
            prepared.push(ValidatedBackfillVector {
                surrogate,
                sys_from,
                floats,
            });
        }
        Ok(prepared)
    }

    /// Insert validated vectors into `target.store_key` and settle once when any
    /// row landed. If `replace_implicit_store` is set, removes any unconfigured
    /// pre-existing `vector_collections` entry on `target.store_key` first.
    pub(in crate::data::executor) fn apply_backfill_vectors(
        &mut self,
        target: &VectorBackfillTarget<'_>,
        prepared: Vec<ValidatedBackfillVector>,
    ) -> crate::Result<usize> {
        if target.replace_implicit_store && self.vector_collections.contains_key(target.store_key) {
            self.vector_collections.remove(target.store_key);
            let db = target.store_key.0;
            let tenant = target.store_key.1;
            let coll = target.collection;
            let field = target.effective_field;
            self.vector_doc_map.retain(|(d, t, c, f, _), _| {
                !(*d == db && *t == tenant && c == coll && f == field)
            });
        }
        if prepared.is_empty() {
            return Ok(0);
        }
        let mut inserted = 0usize;
        for row in prepared {
            self.ensure_vector_collection(target.store_key, target.config_key, row.floats.len())?;
            let storage_key = StorageKey::for_surrogate(row.surrogate);
            if self.remove_then_insert_vector_field(
                VectorFieldInsert {
                    database_id: target.database_id,
                    tid: target.tid,
                    index_key: target.store_key.clone(),
                    collection: target.collection,
                    field_name: target.effective_field,
                    storage_key,
                    floats: row.floats,
                    sys_from: row.sys_from,
                },
                &mut Vec::new(),
            )? {
                inserted += 1;
            }
        }
        if inserted > 0 && !self.recording_redo_undo() {
            self.settle_vector_collection(target.store_key);
        }
        Ok(inserted)
    }

    /// Build the effective `IndexConfig` stored at `config_key`.
    pub(in crate::data::executor) fn config_for_backfill(
        &self,
        config_key: &VectorIndexKey,
    ) -> IndexConfig {
        vector_index_config_for(&self.index_configs, &self.vector_params, config_key)
    }
}

#[cfg(test)]
#[path = "sparse_vector_backfill_tests.rs"]
mod tests;
