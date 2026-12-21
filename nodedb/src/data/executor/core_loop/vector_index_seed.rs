// SPDX-License-Identifier: BUSL-1.1

//! Boot-time seeding of the per-core vector-index configuration
//! (`vector_params` + `index_configs`) from the durable system catalog.
//!
//! A `CREATE VECTOR INDEX`'s build parameters reach the Data Plane at
//! runtime as a WAL `VectorParams` record, which is NOT crash-durable: a
//! `kill -9` before the WAL group-commit flush loses it, so on reopen the
//! core has no idea the collection carries a vector index. Left unseeded,
//! the redb HNSW rebuild ([`CoreLoop::rebuild_vector_indexes_from_store`])
//! finds no registered field and re-indexes nothing, and post-restart
//! vector search returns empty.
//!
//! [`CoreLoop::seed_vector_index_params`] closes that gap: it is called
//! with the catalog-sourced [`nodedb_types::StoredVectorIndexParams`]
//! entries (built by
//! `crate::bootstrap::data_plane::load_vector_index_param_seed`) before
//! the redb HNSW rebuild, reproducing the exact `HnswParams` + `IndexConfig`
//! mapping the live `execute_set_vector_params` CREATE path produces.

use crate::engine::vector::distance::DistanceMetric;
use crate::engine::vector::hnsw::HnswParams;
use crate::engine::vector::index_config::{
    DEFAULT_IVF_CELLS, DEFAULT_IVF_NPROBE, DEFAULT_PQ_M, IndexConfig, IndexType,
};

use super::state::CoreLoop;

impl CoreLoop {
    /// Insert every catalog-sourced vector-index configuration into
    /// `vector_params` + `index_configs`, keyed exactly as
    /// `execute_set_vector_params` keys a live `CREATE VECTOR INDEX`.
    /// Called once at core startup, before the durable HNSW rebuild.
    ///
    /// Keys on the stored entry's own database, matching how
    /// `execute_set_vector_params` keys a live `CREATE VECTOR INDEX` from
    /// `task.request.database_id`.
    pub fn seed_vector_index_params(&mut self, entries: &[nodedb_types::StoredVectorIndexParams]) {
        for e in entries {
            let key = CoreLoop::vector_index_key(
                e.database_id,
                e.tenant_id,
                &e.collection,
                &e.field_name,
            );
            let (params, config) = build_index_config_from_stored(e);
            if e.dim > 0 {
                self.declared_dims.insert(key.clone(), e.dim);
            }
            self.vector_params.insert(key.clone(), params);
            // A collection the checkpoint restored takes the catalog's index
            // configuration, which is the source of truth for its type.
            if let Some(coll) = self.vector_collections.get_mut(&key) {
                coll.set_index_config(config.clone());
            }
            self.index_configs.insert(key, config);
        }
    }
}

/// Build the `(HnswParams, IndexConfig)` pair for a stored vector-index
/// entry, replicating the string-to-enum mapping and zero-value defaults
/// of the live `execute_set_vector_params` CREATE path. There is no
/// "existing config" fallback: on a fresh boot seed the durable entry is
/// the sole source of truth. An unrecognized metric string defaults to
/// `Cosine` (the CREATE-time default); durable entries are always written
/// with a validated, lowercased metric.
fn build_index_config_from_stored(
    e: &nodedb_types::StoredVectorIndexParams,
) -> (HnswParams, IndexConfig) {
    let metric_str = if e.metric.is_empty() {
        "cosine"
    } else {
        e.metric.as_str()
    };
    let metric_enum = match metric_str {
        "l2" | "euclidean" => DistanceMetric::L2,
        "cosine" => DistanceMetric::Cosine,
        "inner_product" | "ip" | "dot" => DistanceMetric::InnerProduct,
        "manhattan" | "l1" => DistanceMetric::Manhattan,
        "chebyshev" | "linf" => DistanceMetric::Chebyshev,
        "hamming" => DistanceMetric::Hamming,
        "jaccard" => DistanceMetric::Jaccard,
        "pearson" => DistanceMetric::Pearson,
        _ => DistanceMetric::Cosine,
    };

    let idx_type = IndexType::parse(&e.index_type).unwrap_or_default();

    let resolved_m = if e.m > 0 { e.m } else { 16 };
    let resolved_ef = if e.ef_construction > 0 {
        e.ef_construction
    } else {
        200
    };
    let resolved_pq_m = if e.pq_m > 0 { e.pq_m } else { DEFAULT_PQ_M };
    let resolved_ivf_cells = if e.ivf_cells > 0 {
        e.ivf_cells
    } else {
        DEFAULT_IVF_CELLS
    };
    let resolved_ivf_nprobe = if e.ivf_nprobe > 0 {
        e.ivf_nprobe
    } else {
        DEFAULT_IVF_NPROBE
    };

    let params = HnswParams {
        m: resolved_m,
        m0: resolved_m * 2,
        ef_construction: resolved_ef,
        metric: metric_enum,
        dtype: nodedb_types::vector_dtype::VectorStorageDtype::F32,
    };

    let config = IndexConfig {
        hnsw: params.clone(),
        index_type: idx_type,
        pq_m: resolved_pq_m,
        ivf_cells: resolved_ivf_cells,
        ivf_nprobe: resolved_ivf_nprobe,
        declared_dim: e.dim,
    };

    (params, config)
}

#[cfg(test)]
#[path = "vector_index_seed_tests.rs"]
mod tests;
