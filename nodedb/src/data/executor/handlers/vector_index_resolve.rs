// SPDX-License-Identifier: BUSL-1.1

//! Unified vector index key, target field, metric, and dimension resolution.
//!
//! Collection-level vector indexes store their DDL configuration under the
//! bare collection key `"{collection}"` while document puts and backfills
//! store vectors under `"{collection}:{effective_field}"`. Searching and
//! lifecycle handlers use these helpers so both key layouts stay consistent.

use nodedb_types::columnar::ColumnType;
use nodedb_types::{DatabaseId, vector_distance::DistanceMetric};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::vector_direct_row::VectorIndexKey;
use crate::types::TenantId;

use super::point::apply_put::vector::fields::DEFAULT_VECTOR_FIELD;

/// Config key, resolved document/column field name, and vector storage key for
/// one `(database, tenant, collection, field_name)` target.
pub(in crate::data::executor) struct TargetVectorIndexKey {
    /// Key under which `vector_params`, `index_configs`, and `declared_dims`
    /// store this index's declaration (`"{coll}"` or `"{coll}:{field}"`).
    pub config_key: VectorIndexKey,
    /// Document field or column covered by the index (`"embedding"` fallback
    /// for collection-level DDL when schema has no unique vector column).
    pub effective_field: String,
    /// Key under which `vector_collections` stores HNSW/IVF segments
    /// (`"{coll}:{effective_field}"`, or `"{coll}"` for `primary='vector'`).
    pub store_key: VectorIndexKey,
}

impl CoreLoop {
    /// Resolve the document field / column covered by a vector index declaration
    /// when `field_name` is empty on a collection-level index.
    pub(in crate::data::executor) fn resolve_target_vector_field(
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
        let strict_fields = self.strict_vector_fields(database_id, tid, collection);
        if strict_fields
            .iter()
            .any(|(name, _)| name == DEFAULT_VECTOR_FIELD)
        {
            return DEFAULT_VECTOR_FIELD.to_string();
        }
        if strict_fields.len() == 1 {
            return strict_fields[0].0.clone();
        }
        if let Some(config) = self.doc_config(database_id, tid, collection) {
            if let Some(ref vp) = config.vector_primary {
                return vp.vector_field.clone();
            }
            if config
                .vector_fields
                .iter()
                .any(|(name, _)| name == DEFAULT_VECTOR_FIELD)
            {
                return DEFAULT_VECTOR_FIELD.to_string();
            }
            if config.vector_fields.len() == 1 {
                return config.vector_fields[0].0.clone();
            }
        }
        DEFAULT_VECTOR_FIELD.to_string()
    }

    /// Resolve `config_key`, `effective_field`, and `store_key` together.
    pub(in crate::data::executor) fn resolve_target_store_key(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        field_name: &str,
    ) -> TargetVectorIndexKey {
        let config_key = Self::vector_index_key(database_id, tid, collection, field_name);
        let effective_field =
            self.resolve_target_vector_field(database_id, tid, collection, field_name);
        let store_key = Self::vector_index_key(database_id, tid, collection, &effective_field);
        TargetVectorIndexKey {
            config_key,
            effective_field,
            store_key,
        }
    }

    /// Resolve the live `vector_collections` key for lifecycle operations
    /// (`QueryStats`, `Seal`, `CompactIndex`, `Rebuild`) on `(collection, field_name)`.
    pub(in crate::data::executor) fn resolve_target_live_key(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        field_name: &str,
    ) -> VectorIndexKey {
        let TargetVectorIndexKey {
            config_key,
            store_key,
            ..
        } = self.resolve_target_store_key(database_id, tid, collection, field_name);
        if self.vector_collections.contains_key(&config_key) {
            return config_key;
        }
        if field_name.is_empty() {
            if self.vector_collections.contains_key(&store_key) {
                return store_key;
            }
            if let Ok(resolved) =
                self.resolve_vector_index_key(database_id, tid, collection, field_name)
                && self.vector_collections.contains_key(&resolved)
            {
                return resolved;
            }
        } else {
            let bare_key = Self::vector_index_key(database_id, tid, collection, "");
            if self.vector_collections.contains_key(&bare_key) {
                return bare_key;
            }
        }
        config_key
    }

    /// Candidate config keys ordered by specificity for `(collection, field_name)`.
    fn vector_config_candidates(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        field_name: &str,
    ) -> Vec<VectorIndexKey> {
        let TargetVectorIndexKey {
            config_key,
            effective_field,
            store_key,
        } = self.resolve_target_store_key(database_id, tid, collection, field_name);
        let bare_key = Self::vector_index_key(database_id, tid, collection, "");
        let mut keys = Vec::new();
        let mut push_unique = |k: VectorIndexKey| {
            if !keys.contains(&k) {
                keys.push(k);
            }
        };
        if let Ok(live) = self.resolve_vector_index_key(database_id, tid, collection, field_name) {
            push_unique(live);
        }
        push_unique(config_key);
        push_unique(store_key);
        if field_name.is_empty()
            || field_name == effective_field
            || field_name == DEFAULT_VECTOR_FIELD
        {
            push_unique(bare_key);
        }
        if field_name.is_empty() {
            let db = DatabaseId::new(database_id);
            let tenant = TenantId::new(tid);
            let prefix = format!("{collection}:");
            let mut single: Option<VectorIndexKey> = None;
            let mut multiple = false;
            for k in self.index_configs.keys().chain(self.vector_params.keys()) {
                if k.0 == db && k.1 == tenant && k.2.starts_with(&prefix) {
                    if let Some(ref first) = single {
                        if first != k {
                            multiple = true;
                            break;
                        }
                    } else {
                        single = Some(k.clone());
                    }
                }
            }
            if !multiple && let Some(k) = single {
                push_unique(k);
            }
        }
        keys
    }

    /// Resolve the configured distance metric for `(collection, field_name)`,
    /// checking `index_configs`, `vector_primary`, and `vector_params`, and
    /// falling back to `DistanceMetric::L2` when unconfigured.
    pub(in crate::data::executor) fn resolve_vector_index_metric(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        field_name: &str,
    ) -> DistanceMetric {
        let candidates = self.vector_config_candidates(database_id, tid, collection, field_name);
        // Unconfigured document collections lazily materialize a VectorCollection
        // with HnswParams::default() (Cosine); check only explicit index configs
        // before falling back to L2.
        for key in &candidates {
            if let Some(cfg) = self.index_configs.get(key) {
                return cfg.hnsw.metric;
            }
        }
        if let Some(config) = self.doc_config(database_id, tid, collection)
            && let Some(ref vp) = config.vector_primary
            && (field_name.is_empty() || vp.vector_field == field_name)
        {
            return vp.metric;
        }
        for key in &candidates {
            if let Some(params) = self.vector_params.get(key) {
                return params.metric;
            }
        }
        DistanceMetric::L2
    }

    /// Return `Some(dim)` (`0` if configured without an explicit dimension) when a
    /// vector index is registered or declared on `(collection, field_name)` even
    /// if no rows have materialized yet; return `None` when unconfigured.
    pub(in crate::data::executor) fn configured_vector_dim(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        field_name: &str,
        effective_key: &VectorIndexKey,
    ) -> Option<usize> {
        if let Some(coll) = self.vector_collections.get(effective_key) {
            return Some(coll.dim());
        }
        let target_field =
            self.resolve_target_vector_field(database_id, tid, collection, field_name);
        let candidates = self.vector_config_candidates(database_id, tid, collection, field_name);
        for key in &candidates {
            if let Some(coll) = self.vector_collections.get(key) {
                return Some(coll.dim());
            }
            if let Some(&dim) = self.declared_dims.get(key)
                && dim > 0
            {
                return Some(dim);
            }
            if let Some(cfg) = self.index_configs.get(key)
                && cfg.declared_dim > 0
            {
                return Some(cfg.declared_dim);
            }
        }
        if let Some(config) = self.doc_config(database_id, tid, collection) {
            if let Some(ref vp) = config.vector_primary
                && (field_name.is_empty() || vp.vector_field == field_name)
            {
                return Some(vp.dim as usize);
            }
            if let Some((_, dim)) = self
                .strict_vector_fields(database_id, tid, collection)
                .into_iter()
                .find(|(name, _)| *name == target_field)
            {
                return Some(dim as usize);
            }
            if let Some((_, dim)) = config
                .vector_fields
                .iter()
                .find(|(name, _)| *name == target_field)
            {
                return Some(*dim);
            }
        }
        if candidates
            .iter()
            .any(|k| self.index_configs.contains_key(k) || self.vector_params.contains_key(k))
        {
            return Some(0);
        }
        None
    }
}

#[cfg(test)]
#[path = "vector_index_resolve_tests.rs"]
mod tests;
