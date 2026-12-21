// SPDX-License-Identifier: BUSL-1.1

//! Decode one WAL `VectorParams` record and re-register the index
//! configuration it carries.
//!
//! Split out of `wal_replay_vector` so that file stays focused on driving the
//! record scan. The tuple shape lives here with the encoder it mirrors
//! (`control::server::wal_dispatch::vector`).

use crate::data::executor::core_loop::CoreLoop;
use crate::engine::vector::distance::DistanceMetric;
use crate::engine::vector::hnsw::HnswParams;

/// The `VectorParams` payload the WAL writer encodes: `(collection, m,
/// ef_construction, metric, index_type, pq_m, ivf_cells, ivf_nprobe,
/// field_name, dim)`.
type VectorParamsPayload = (
    String,
    usize,
    usize,
    String,
    String,
    usize,
    usize,
    usize,
    String,
    usize,
);

impl CoreLoop {
    /// Restore the vector-index configuration a `VectorParams` record carries.
    ///
    /// A record for a tombstoned collection is counted in `skipped` and
    /// otherwise ignored. A payload that does not decode, or that names an
    /// unknown metric, is a committed record this build cannot apply. Replay
    /// halts on it.
    pub(in crate::data::executor) fn restore_vector_params_record(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        record_lsn: u64,
        payload: &[u8],
        tombstones: &nodedb_wal::replay::filter::DatabaseTombstones<'_>,
        skipped: &mut usize,
    ) {
        let (collection, m, ef_construction, metric, _it, _pq, _ic, _ip, field_name, dim) =
            match zerompk::from_msgpack::<VectorParamsPayload>(payload) {
                Ok(decoded) => decoded,
                Err(e) => {
                    self.replay_record_unapplied(
                        "vector",
                        "params_decode",
                        record_lsn,
                        &format!("VectorParams payload does not decode: {e}"),
                    );
                    *skipped += 1;
                    return;
                }
            };
        if tombstones.is_tombstoned(tenant_id, &collection, record_lsn) {
            *skipped += 1;
            return;
        }
        let index_key =
            CoreLoop::vector_index_key(database_id, tenant_id, &collection, &field_name);
        // An empty metric keeps the configured one, as the live
        // `execute_set_vector_params` does. With none configured it is cosine.
        let metric_enum = match metric.as_str() {
            "" => self
                .vector_params
                .get(&index_key)
                .map_or(DistanceMetric::Cosine, |existing| existing.metric),
            "l2" | "euclidean" => DistanceMetric::L2,
            "cosine" => DistanceMetric::Cosine,
            "inner_product" | "ip" | "dot" => DistanceMetric::InnerProduct,
            "manhattan" | "l1" => DistanceMetric::Manhattan,
            "chebyshev" | "linf" => DistanceMetric::Chebyshev,
            "hamming" => DistanceMetric::Hamming,
            "jaccard" => DistanceMetric::Jaccard,
            "pearson" => DistanceMetric::Pearson,
            unknown => {
                self.replay_record_unapplied(
                    "vector",
                    "params_metric",
                    record_lsn,
                    &format!("VectorParams for '{collection}' names unknown metric '{unknown}'"),
                );
                *skipped += 1;
                return;
            }
        };
        let params = HnswParams {
            m,
            m0: m * 2,
            ef_construction,
            metric: metric_enum,
            dtype: nodedb_types::vector_dtype::VectorStorageDtype::F32,
        };
        if dim > 0 {
            self.declared_dims.insert(index_key.clone(), dim);
        }
        self.vector_params.insert(index_key, params);
        tracing::debug!(
            core = self.core_id,
            %collection,
            field = %field_name,
            dim,
            m,
            ef_construction,
            %metric,
            "WAL replay: restored vector params"
        );
    }
}

#[cfg(test)]
#[path = "wal_replay_vector_params_tests.rs"]
mod tests;
