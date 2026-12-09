// SPDX-License-Identifier: BUSL-1.1

//! Vector index parameter configuration handler (SET VECTOR PARAMS / CREATE VECTOR INDEX).
//!
//! Extracted from `vector.rs` to keep file sizes within the 500-line limit.

use tracing::debug;

use crate::bridge::envelope::{ErrorCode, Priority, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::sparse_vector_backfill::VectorBackfillTarget;
use crate::data::executor::handlers::vector::SetVectorParamsInput;
use crate::data::executor::handlers::vector_index_resolve::TargetVectorIndexKey;
use crate::data::executor::sparse_body_format::SparseBodyFormat;
use crate::engine::vector::distance::DistanceMetric;
use crate::engine::vector::hnsw::HnswParams;
use crate::engine::vector::index_config;
use crate::types::{DatabaseId, TenantId};

impl CoreLoop {
    pub(in crate::data::executor) fn execute_set_vector_params(
        &mut self,
        params: SetVectorParamsInput<'_>,
    ) -> Response {
        let SetVectorParamsInput {
            task,
            tid,
            collection,
            field_name,
            dim,
            m,
            ef_construction,
            metric,
            index_type,
            pq_m,
            ivf_cells,
            ivf_nprobe,
        } = params;
        debug!(core = self.core_id, %collection, field = field_name, m, ef_construction, %metric, %index_type, "set vector params");
        let database_id = task.request.database_id.as_u64();
        let TargetVectorIndexKey {
            config_key: index_key,
            effective_field,
            store_key,
        } = self.resolve_target_store_key(database_id, tid, collection, field_name);

        // Zero / empty inputs mean "preserve existing value if present, else default".
        // This keeps ALTER SET (index_type = ...) from clobbering m / ef_construction
        // that were set at CREATE time but not re-specified in the ALTER clause.
        let existing = self.index_configs.get(&index_key).cloned();
        let store_materialized = self.vector_collections.contains_key(&index_key)
            || (store_key != index_key
                && self.vector_collections.contains_key(&store_key)
                && !self.index_configs.contains_key(&store_key));

        let resolved_metric_str: String = if metric.is_empty() {
            existing
                .as_ref()
                .map(|c| {
                    match c.hnsw.metric {
                        DistanceMetric::L2 => "l2",
                        DistanceMetric::Cosine => "cosine",
                        DistanceMetric::InnerProduct => "inner_product",
                        DistanceMetric::Manhattan => "manhattan",
                        DistanceMetric::Chebyshev => "chebyshev",
                        DistanceMetric::Hamming => "hamming",
                        DistanceMetric::Jaccard => "jaccard",
                        DistanceMetric::Pearson => "pearson",
                        _ => "cosine",
                    }
                    .to_string()
                })
                .unwrap_or_else(|| "cosine".into())
        } else {
            metric.to_string()
        };

        let metric_enum = match resolved_metric_str.as_str() {
            "l2" | "euclidean" => DistanceMetric::L2,
            "cosine" => DistanceMetric::Cosine,
            "inner_product" | "ip" | "dot" => DistanceMetric::InnerProduct,
            "manhattan" | "l1" => DistanceMetric::Manhattan,
            "chebyshev" | "linf" => DistanceMetric::Chebyshev,
            "hamming" => DistanceMetric::Hamming,
            "jaccard" => DistanceMetric::Jaccard,
            "pearson" => DistanceMetric::Pearson,
            _ => {
                return self.response_error(
                    task,
                    ErrorCode::DataException {
                        detail: format!(
                            "unknown metric '{resolved_metric_str}'; supported: l2, cosine, inner_product, manhattan, chebyshev, hamming, jaccard, pearson"
                        ),
                    },
                );
            }
        };

        let idx_type = if index_type.is_empty() {
            existing
                .as_ref()
                .map(|c| c.index_type.clone())
                .unwrap_or_default()
        } else {
            match crate::engine::vector::index_config::IndexType::parse(index_type) {
                Some(t) => t,
                None => {
                    return self.response_error(
                        task,
                        ErrorCode::DataException {
                            detail: format!(
                                "unknown index_type '{index_type}'; supported: hnsw, hnsw_pq, ivf_pq"
                            ),
                        },
                    );
                }
            }
        };

        let resolved_m = if m > 0 {
            m
        } else {
            existing.as_ref().map(|c| c.hnsw.m).unwrap_or(16)
        };
        let resolved_ef = if ef_construction > 0 {
            ef_construction
        } else {
            existing
                .as_ref()
                .map(|c| c.hnsw.ef_construction)
                .unwrap_or(200)
        };
        let resolved_pq_m = if pq_m > 0 {
            pq_m
        } else {
            existing
                .as_ref()
                .map_or(index_config::DEFAULT_PQ_M, |c| c.pq_m)
        };
        let resolved_ivf_cells = if ivf_cells > 0 {
            ivf_cells
        } else {
            existing
                .as_ref()
                .map_or(index_config::DEFAULT_IVF_CELLS, |c| c.ivf_cells)
        };
        let resolved_ivf_nprobe = if ivf_nprobe > 0 {
            ivf_nprobe
        } else {
            existing
                .as_ref()
                .map_or(index_config::DEFAULT_IVF_NPROBE, |c| c.ivf_nprobe)
        };

        let params = HnswParams {
            m: resolved_m,
            m0: resolved_m * 2,
            ef_construction: resolved_ef,
            metric: metric_enum,
            dtype: nodedb_types::vector_dtype::VectorStorageDtype::F32,
        };

        // `0` means the statement did not declare a dimension (ALTER, or a
        // pre-DIM index): keep whatever was declared before rather than
        // erasing an enforced width.
        let resolved_dim = if dim > 0 {
            dim
        } else {
            existing.as_ref().map(|c| c.declared_dim).unwrap_or(0)
        };

        let config = crate::engine::vector::index_config::IndexConfig {
            hnsw: params.clone(),
            index_type: idx_type,
            pq_m: resolved_pq_m,
            ivf_cells: resolved_ivf_cells,
            ivf_nprobe: resolved_ivf_nprobe,
            declared_dim: resolved_dim,
        };

        if let Some(ref prev) = existing
            && store_materialized
        {
            if *prev == config {
                // Identical parameters re-delivered by committed post-apply
                // after leader preflight: idempotent no-op.
                return self.response_ok(task);
            }
            return self.response_error(
                task,
                ErrorCode::Unsupported {
                    detail: "changing vector index params after the index holds vectors is not \
                             supported; drop and recreate the collection"
                        .into(),
                },
            );
        }

        if resolved_dim > 0
            && let Err(e) = super::vector_settle::check_ivf_dim(&config, resolved_dim)
        {
            return self.response_error(task, e);
        }

        let body_format =
            self.sparse_body_format(DatabaseId::new(database_id), TenantId::new(tid), collection);
        if matches!(body_format, SparseBodyFormat::VectorSidecar) && store_materialized {
            return self.response_error(
                task,
                ErrorCode::Unsupported {
                    detail: "changing vector index params after the index holds vectors is not \
                             supported; drop and recreate the collection"
                        .into(),
                },
            );
        }

        // Committed `post_apply` fans out at `Priority::Background` (mirrors
        // boot recovery semantics: install parameters cleanly and warn-skip
        // any historical invalid rows), whereas live DDL preflight fails closed
        // before mutating catalog/core state.
        let skip_invalid = task.request.priority == Priority::Background;
        let is_non_sparse = self.is_non_sparse_collection(database_id, tid, collection);
        let replace_implicit_store = existing.is_none()
            && !is_non_sparse
            && !matches!(body_format, SparseBodyFormat::VectorSidecar)
            && self.vector_collections.contains_key(&store_key)
            && !self.index_configs.contains_key(&store_key);

        let backfill_target = VectorBackfillTarget {
            database_id,
            tid,
            collection,
            effective_field: &effective_field,
            config_key: &index_key,
            store_key: &store_key,
            config: &config,
            declared_dim: resolved_dim,
            replace_implicit_store,
            skip_invalid,
        };

        let prepared_rows = if is_non_sparse {
            match self.engine_live_rows_with_ordinals(database_id, tid, collection) {
                Ok(rows) if !rows.is_empty() => {
                    match self.prepare_backfill_vectors(&backfill_target, rows) {
                        Ok(prepared) => Some(prepared),
                        Err(e) => {
                            if skip_invalid {
                                tracing::warn!(core = self.core_id, %collection, error = %e, "non-sparse vector backfill skipped");
                                Some(Vec::new())
                            } else {
                                return self.response_error(task, e);
                            }
                        }
                    }
                }
                Ok(_) => None,
                Err(e) => return self.response_error(task, e),
            }
        } else if !matches!(body_format, SparseBodyFormat::VectorSidecar) {
            match self.collect_sparse_backfill_rows(database_id, tid, collection, &body_format) {
                Ok(rows) if !rows.is_empty() => {
                    match self.prepare_backfill_vectors(&backfill_target, rows) {
                        Ok(prepared) => Some(prepared),
                        Err(e) => return self.response_error(task, e),
                    }
                }
                Ok(_) => Some(Vec::new()),
                Err(e) => return self.response_error(task, e),
            }
        } else {
            None
        };

        if resolved_dim > 0 {
            self.declared_dims.insert(index_key.clone(), resolved_dim);
        }
        self.vector_params.insert(index_key.clone(), params);
        self.index_configs.insert(index_key.clone(), config.clone());

        if let Some(prepared) = prepared_rows {
            let had_non_empty_rows = !prepared.is_empty();
            match self.apply_backfill_vectors(&backfill_target, prepared) {
                Ok(inserted) => {
                    if is_non_sparse
                        && inserted == 0
                        && had_non_empty_rows
                        && resolved_dim > 0
                        && let Err(e) =
                            self.ensure_vector_collection(&store_key, &index_key, resolved_dim)
                    {
                        return self.response_error(task, e);
                    }
                }
                Err(e) => return self.response_error(task, e),
            }
        }
        self.response_ok(task)
    }
}
