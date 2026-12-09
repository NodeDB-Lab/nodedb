// SPDX-License-Identifier: BUSL-1.1

//! Vector index backfill for Columnar and KV collections, shared by live
//! `CREATE VECTOR INDEX` and boot recovery.

use crate::data::executor::core_loop::CoreLoop;

use super::sparse_vector_backfill::VectorBackfillTarget;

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
        self.resolve_target_vector_field(database_id, tid, collection, field_name)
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
            self.resolve_target_vector_field(database_id, tid, collection, field_name);
        let config_key = Self::vector_index_key(database_id, tid, collection, field_name);
        let store_key = Self::vector_index_key(database_id, tid, collection, &effective_field);
        let config = self.config_for_backfill(&config_key);
        let target = VectorBackfillTarget {
            database_id,
            tid,
            collection,
            effective_field: &effective_field,
            config_key: &config_key,
            store_key: &store_key,
            config: &config,
            declared_dim,
            replace_implicit_store: false,
            skip_invalid,
        };
        let prepared = self.prepare_backfill_vectors(&target, rows)?;
        let inserted = self.apply_backfill_vectors(&target, prepared)?;
        if inserted == 0 && declared_dim > 0 {
            self.ensure_vector_collection(&store_key, &config_key, declared_dim)?;
        }
        Ok(inserted)
    }
}
