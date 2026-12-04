// SPDX-License-Identifier: BUSL-1.1

//! Vector index backfill for Columnar and KV collections, shared by live
//! `CREATE VECTOR INDEX` and boot recovery.

use nodedb_types::columnar::ColumnType;
use nodedb_types::{StorageKey, Value};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::doc_format::decode_document_value;
use crate::data::executor::handlers::point::apply_put::{
    VectorFieldInsert, field_dimension_mismatch,
};
use crate::data::executor::vector_string::floats_from_value;
use crate::types::{DatabaseId, TenantId};

/// Default vector column name for collection-level (unnamed-field) indexes.
const DEFAULT_VECTOR_FIELD: &str = "embedding";

/// Parameters for [`CoreLoop::backfill_engine_vector_index`].
pub(in crate::data::executor) struct EngineVectorBackfill<'a> {
    pub database_id: u64,
    pub tid: u64,
    pub collection: &'a str,
    /// Declared vector index field name, or `""` for a collection-level index.
    pub field_name: &'a str,
    /// Declared vector width, or `0` when unspecified.
    pub declared_dim: usize,
    /// When `true` (boot recovery), log and skip rows whose vector fails width
    /// or type validation rather than aborting the backfill.
    pub skip_invalid: bool,
}

impl CoreLoop {
    /// Resolve the effective vector column name when `field_name` is empty on
    /// a collection-level index.
    pub(in crate::data::executor) fn resolve_engine_vector_field(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        field_name: &str,
    ) -> String {
        if !field_name.is_empty() {
            return field_name.to_string();
        }
        let key = (
            DatabaseId::new(database_id),
            TenantId::new(tid),
            collection.to_string(),
        );
        if let Some(engine) = self.columnar_engines.get(&key) {
            let schema = engine.schema();
            if schema
                .columns
                .iter()
                .any(|c| c.name == DEFAULT_VECTOR_FIELD)
            {
                return DEFAULT_VECTOR_FIELD.to_string();
            }
            let vec_cols: Vec<&str> = schema
                .columns
                .iter()
                .filter(|c| matches!(c.column_type, ColumnType::Vector(_)))
                .map(|c| c.name.as_str())
                .collect();
            if vec_cols.len() == 1 {
                return vec_cols[0].to_string();
            }
        }
        DEFAULT_VECTOR_FIELD.to_string()
    }

    /// Backfill existing live Columnar or KV rows into `self.vector_collections`
    /// for one vector index definition.
    pub(in crate::data::executor) fn backfill_engine_vector_index(
        &mut self,
        params: EngineVectorBackfill<'_>,
    ) -> crate::Result<usize> {
        let EngineVectorBackfill {
            database_id,
            tid,
            collection,
            field_name,
            declared_dim,
            skip_invalid,
        } = params;
        let rows = self.engine_live_rows_with_ordinals(database_id, tid, collection)?;
        if rows.is_empty() {
            return Ok(0);
        }
        let effective_field =
            self.resolve_engine_vector_field(database_id, tid, collection, field_name);
        let config_key = Self::vector_index_key(database_id, tid, collection, field_name);
        let store_key = Self::vector_index_key(database_id, tid, collection, &effective_field);
        let mut inserted = 0usize;

        for (surrogate, sys_from, body) in rows {
            let Ok(Value::Object(obj)) = decode_document_value(&body) else {
                continue;
            };
            let Some(raw_val) = obj.get(&effective_field) else {
                continue;
            };
            let floats = match floats_from_value(collection, &effective_field, raw_val) {
                Ok(Some(f)) => f,
                Ok(None) => continue,
                Err(e @ crate::Error::DataException { .. }) if skip_invalid => {
                    tracing::warn!(
                        core = self.core_id,
                        %collection,
                        field = %effective_field,
                        error = %e,
                        "vector backfill skipped invalid row"
                    );
                    continue;
                }
                Err(e) => return Err(e),
            };
            let width_check = self
                .check_vector_width(&store_key, &effective_field, floats.len())
                .and_then(|()| {
                    if declared_dim > 0 && floats.len() != declared_dim {
                        Err(field_dimension_mismatch(
                            &effective_field,
                            declared_dim,
                            floats.len(),
                        ))
                    } else {
                        Ok(())
                    }
                });
            if let Err(e) = width_check {
                if skip_invalid && matches!(e, crate::Error::DataException { .. }) {
                    tracing::warn!(
                        core = self.core_id,
                        %collection,
                        field = %effective_field,
                        error = %e,
                        "vector backfill skipped mismatched row"
                    );
                    continue;
                }
                return Err(e);
            }
            self.ensure_vector_collection(&store_key, &config_key, floats.len())?;
            let storage_key = StorageKey::for_surrogate(surrogate);
            if self.remove_then_insert_vector_field(
                VectorFieldInsert {
                    database_id,
                    tid,
                    index_key: store_key.clone(),
                    collection,
                    field_name: &effective_field,
                    storage_key,
                    floats,
                    sys_from,
                },
                &mut Vec::new(),
            )? {
                inserted += 1;
            }
        }

        if inserted == 0 && declared_dim > 0 {
            self.ensure_vector_collection(&store_key, &config_key, declared_dim)?;
        }
        if inserted > 0 && !self.recording_redo_undo() {
            self.settle_vector_collection(&store_key);
        }
        Ok(inserted)
    }
}
