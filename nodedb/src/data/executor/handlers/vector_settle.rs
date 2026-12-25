// SPDX-License-Identifier: BUSL-1.1

//! Vector collection construction and post-write settling.
//!
//! Every vector index, whatever its type, is one `VectorCollection` built
//! from the index configuration `CREATE VECTOR INDEX` set. After a write the
//! collection settles: a full growing segment seals and its HNSW build goes
//! to the core's builder queue, and an IVF-PQ collection that holds its training
//! threshold trains and moves its buffered vectors into the IVF-PQ index.

use std::collections::HashMap;

use tracing::{error, info};

use nodedb_types::VectorPrimaryConfig;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::vector_direct_row::VectorIndexKey;
use crate::engine::vector::collection::VectorCollection;
use crate::engine::vector::hnsw::HnswParams;
use crate::engine::vector::index_config::{IndexConfig, IndexType};

/// Build an [`IndexConfig`] from a collection's [`VectorPrimaryConfig`].
///
/// `vp.quantization` lives on [`VectorCollection::set_quantization`] rather
/// than [`IndexConfig`]; callers that instantiate a `VectorCollection` apply it
/// directly (see [`CoreLoop::ensure_vector_collection`]).
fn index_config_from_vector_primary(vp: &VectorPrimaryConfig) -> IndexConfig {
    let m = usize::from(vp.m);
    IndexConfig {
        hnsw: HnswParams {
            m,
            m0: m.saturating_mul(2),
            ef_construction: usize::from(vp.ef_construction),
            metric: vp.metric,
            dtype: vp.storage_dtype,
        },
        declared_dim: vp.dim as usize,
        ..IndexConfig::default()
    }
}

/// The configuration a new collection under `key` is built with, ordered:
/// `index_configs` > `vector_primary` > `vector_params` > default.
pub(in crate::data::executor) fn vector_index_config_for(
    index_configs: &HashMap<VectorIndexKey, IndexConfig>,
    vector_params: &HashMap<VectorIndexKey, HnswParams>,
    vector_primary: Option<&VectorPrimaryConfig>,
    key: &VectorIndexKey,
) -> IndexConfig {
    if let Some(config) = index_configs.get(key) {
        return config.clone();
    }
    if let Some(vp) = vector_primary {
        return index_config_from_vector_primary(vp);
    }
    IndexConfig {
        hnsw: vector_params.get(key).cloned().unwrap_or_default(),
        ..IndexConfig::default()
    }
}

/// An IVF-PQ index splits each vector into `pq_m` equal subvectors, so its
/// dimension must be a multiple of `pq_m`. Any other index type passes.
pub(in crate::data::executor) fn check_ivf_dim(
    config: &IndexConfig,
    dim: usize,
) -> crate::Result<()> {
    if config.index_type == IndexType::IvfPq
        && (config.pq_m == 0 || !dim.is_multiple_of(config.pq_m))
    {
        return Err(crate::Error::DataException {
            detail: format!(
                "an ivf_pq index needs a vector dimension divisible by pq_m {}; got dimension {dim}",
                config.pq_m
            ),
        });
    }
    Ok(())
}

impl CoreLoop {
    /// Return the [`VectorPrimaryConfig`] governing `key`, if `key` names a
    /// vector-primary collection's bare key (`"{collection}"`) or its primary
    /// vector field (`"{collection}:{vp.vector_field}"`).
    pub(in crate::data::executor) fn vector_primary_for_key(
        &self,
        key: &VectorIndexKey,
    ) -> Option<&VectorPrimaryConfig> {
        let (collection, field) = match key.2.split_once(':') {
            Some((coll, field)) => (coll, Some(field)),
            None => (key.2.as_str(), None),
        };
        let vp = self
            .doc_config(key.0.as_u64(), key.1.as_u64(), collection)?
            .vector_primary
            .as_deref()?;
        match field {
            None => Some(vp),
            Some(f) if f == vp.vector_field => Some(vp),
            Some(_) => None,
        }
    }

    /// Build the effective [`IndexConfig`] for `key` using the hierarchy:
    /// `index_configs` > `doc_config.vector_primary` > `vector_params` > default.
    pub(in crate::data::executor) fn effective_vector_index_config(
        &self,
        key: &VectorIndexKey,
    ) -> IndexConfig {
        let vp = self.vector_primary_for_key(key);
        vector_index_config_for(&self.index_configs, &self.vector_params, vp, key)
    }

    /// Create the collection under `key` at `dim` when it does not exist,
    /// from the index configuration registered under `config_key`. A
    /// schemaless field index registers under the bare collection key and
    /// stores under the field-qualified one. Fails as [`check_ivf_dim`] does.
    pub(in crate::data::executor) fn ensure_vector_collection(
        &mut self,
        key: &VectorIndexKey,
        config_key: &VectorIndexKey,
        dim: usize,
    ) -> crate::Result<&mut VectorCollection> {
        if self.vector_collections.contains_key(key) {
            return match self.vector_collections.get_mut(key) {
                Some(coll) => Ok(coll),
                None => Err(crate::Error::Internal {
                    detail: format!("vector collection '{}' disappeared during lookup", key.2),
                }),
            };
        }
        let config = self.effective_vector_index_config(config_key);
        check_ivf_dim(&config, dim)?;
        let vp_quantization = if self.index_configs.contains_key(config_key) {
            None
        } else {
            self.vector_primary_for_key(config_key)
                .map(|vp| vp.quantization)
        };
        Ok(self
            .vector_collections
            .entry(key.clone())
            .or_insert_with(|| {
                let mut coll = VectorCollection::with_seal_threshold_and_config(
                    dim,
                    config,
                    self.vector_tuning.seal_threshold.max(1),
                );
                if let Some(q) = vp_quantization {
                    coll.set_quantization(q);
                }
                coll
            }))
    }

    /// Settle the collection under `key` after a write: seal a full growing
    /// segment and queue its HNSW build, or train an IVF-PQ collection that
    /// holds its training threshold.
    pub(in crate::data::executor) fn settle_vector_collection(&mut self, key: &VectorIndexKey) {
        let seal_key = CoreLoop::vector_build_key(key);
        let memory = self.vector_build_memory(key);
        let Some(coll) = self.vector_collections.get_mut(key) else {
            return;
        };
        if coll.needs_seal()
            && let Some(req) = coll.seal(&seal_key, memory)
        {
            self.queue_sealed_build(key, req);
        }
        self.train_ivf_if_ready(key);
    }

    /// Train the collection under `key` when it is an untrained IVF-PQ
    /// collection holding its training threshold.
    pub(in crate::data::executor) fn train_ivf_if_ready(&mut self, key: &VectorIndexKey) {
        if self
            .vector_collections
            .get(key)
            .is_some_and(|coll| coll.needs_ivf_training())
        {
            self.train_vector_collection_ivf(key);
        }
    }

    /// Settle every collection once boot has restored it: seal a growing
    /// segment replay filled, train an IVF-PQ collection that holds its
    /// threshold, and queue a build for every segment sealed but not yet
    /// built — including segments a checkpoint restored as building. Boot
    /// runs it after WAL replay and the store rebuild, so search uses the
    /// built graphs and IVF-PQ again without waiting for a write.
    pub fn settle_vector_collections_after_boot(&mut self) {
        let keys: Vec<VectorIndexKey> = self.vector_collections.keys().cloned().collect();
        for key in &keys {
            self.settle_vector_collection(key);
        }
        self.queue_unbuilt_segments();
    }

    /// Train the IVF-PQ index of the collection under `key`.
    ///
    /// The write that crossed the threshold is already applied and durable,
    /// so a training error does not fail it. The vectors stay in the exact
    /// buffer, search stays correct, and the next write retries the training.
    fn train_vector_collection_ivf(&mut self, key: &VectorIndexKey) {
        let memory = nodedb_mem::ScopedMemory::new(
            self.governor.clone(),
            key.0,
            key.1,
            nodedb_mem::EngineId::Vector,
        );
        // no-determinism: the wall clock only stamps the training for
        // `SHOW VECTOR INDEX`; no stored state or search depends on it.
        let trained_at_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
        let Some(coll) = self.vector_collections.get_mut(key) else {
            return;
        };
        let threshold = coll.ivf_training_threshold();
        match coll.train_ivf(memory, trained_at_ms) {
            Ok(()) => {
                let trained_on = coll.ivf_index().map_or(0, |ivf| ivf.trained_on());
                info!(
                    core = self.core_id,
                    key = %key.2,
                    threshold,
                    trained_on,
                    "IVF-PQ index trained; buffered vectors moved into it"
                );
                self.checkpoint_coordinator.mark_dirty("vector", trained_on);
            }
            Err(e) => {
                error!(
                    core = self.core_id,
                    key = %key.2,
                    threshold,
                    error = %e,
                    "IVF-PQ training failed; vectors stay in the exact buffer and the next write retries"
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::{
        DatabaseId, VectorPrimaryConfig, vector_ann::VectorQuantization,
        vector_distance::DistanceMetric, vector_dtype::VectorStorageDtype,
    };

    use super::*;
    use crate::data::executor::core_loop::tests::make_core;
    use crate::engine::document::store::CollectionConfig;
    use crate::types::TenantId;

    fn vp_config(metric: DistanceMetric) -> VectorPrimaryConfig {
        VectorPrimaryConfig {
            vector_field: "emb".into(),
            dim: 2,
            quantization: VectorQuantization::Binary,
            m: 32,
            ef_construction: 400,
            metric,
            storage_dtype: VectorStorageDtype::F32,
            ..VectorPrimaryConfig::default()
        }
    }

    #[test]
    fn vector_index_config_for_respects_hierarchy() {
        let key = CoreLoop::vector_index_key(DatabaseId::DEFAULT.as_u64(), 1, "v", "emb");
        let vp = vp_config(DistanceMetric::L2);

        let mut params = HashMap::new();
        params.insert(
            key.clone(),
            HnswParams {
                m: 8,
                m0: 16,
                ef_construction: 100,
                metric: DistanceMetric::InnerProduct,
                dtype: VectorStorageDtype::F32,
            },
        );

        // No index_configs, no vector_primary -> vector_params.
        let from_params = vector_index_config_for(&HashMap::new(), &params, None, &key);
        assert_eq!(from_params.hnsw.metric, DistanceMetric::InnerProduct);
        assert_eq!(from_params.hnsw.m, 8);

        // vector_primary overrides vector_params when index_configs is absent.
        let from_vp = vector_index_config_for(&HashMap::new(), &params, Some(&vp), &key);
        assert_eq!(from_vp.hnsw.metric, DistanceMetric::L2);
        assert_eq!(from_vp.hnsw.m, 32);
        assert_eq!(from_vp.hnsw.m0, 64);
        assert_eq!(from_vp.hnsw.ef_construction, 400);
        assert_eq!(from_vp.declared_dim, 2);

        // Explicit index_configs overrides vector_primary.
        let mut explicit = IndexConfig::default();
        explicit.hnsw.metric = DistanceMetric::Cosine;
        explicit.hnsw.m = 24;
        explicit.hnsw.m0 = 48;
        explicit.hnsw.ef_construction = 300;
        let mut index_configs = HashMap::new();
        index_configs.insert(key.clone(), explicit.clone());
        let from_explicit = vector_index_config_for(&index_configs, &params, Some(&vp), &key);
        assert_eq!(from_explicit, explicit);

        // Default when nothing is configured.
        let from_default = vector_index_config_for(&HashMap::new(), &HashMap::new(), None, &key);
        assert_eq!(from_default, IndexConfig::default());
    }

    #[test]
    fn ensure_vector_collection_uses_vector_primary_and_isolates_other_fields() {
        let (mut core, _req_tx, _resp_rx, _dir) = make_core();
        let db = DatabaseId::DEFAULT;
        let tid = 1u64;

        let mut doc_cfg = CollectionConfig::new("v");
        doc_cfg.vector_primary = Some(Box::new(vp_config(DistanceMetric::L2)));
        core.doc_configs
            .insert((db, TenantId::new(tid), "v".into()), doc_cfg);

        // Bare key and primary field key both inherit vector_primary.
        let bare_key = CoreLoop::vector_index_key(db.as_u64(), tid, "v", "");
        let field_key = CoreLoop::vector_index_key(db.as_u64(), tid, "v", "emb");
        let other_key = CoreLoop::vector_index_key(db.as_u64(), tid, "v", "other");

        assert!(core.vector_primary_for_key(&bare_key).is_some());
        assert!(core.vector_primary_for_key(&field_key).is_some());
        assert!(core.vector_primary_for_key(&other_key).is_none());

        let coll = core
            .ensure_vector_collection(&field_key, &field_key, 2)
            .expect("create primary collection");
        assert_eq!(coll.dim(), 2);
        assert_eq!(coll.params().metric, DistanceMetric::L2);
        assert_eq!(coll.params().m, 32);
        assert_eq!(coll.params().m0, 64);
        assert_eq!(coll.params().ef_construction, 400);
        assert_eq!(coll.codec_plan().quantization(), VectorQuantization::Binary);

        let other_coll = core
            .ensure_vector_collection(&other_key, &other_key, 2)
            .expect("create non-primary field collection");
        assert_eq!(other_coll.params().metric, DistanceMetric::Cosine);
        assert_eq!(other_coll.params().m, 16);
        assert_eq!(other_coll.params().ef_construction, 200);
        assert_eq!(
            other_coll.codec_plan().quantization(),
            VectorQuantization::default()
        );

        // InnerProduct on a separate vector-primary collection.
        let mut ip_cfg = CollectionConfig::new("vip");
        ip_cfg.vector_primary = Some(Box::new(vp_config(DistanceMetric::InnerProduct)));
        core.doc_configs
            .insert((db, TenantId::new(tid), "vip".into()), ip_cfg);
        let ip_key = CoreLoop::vector_index_key(db.as_u64(), tid, "vip", "emb");
        let ip_coll = core
            .ensure_vector_collection(&ip_key, &ip_key, 2)
            .expect("create inner_product primary collection");
        assert_eq!(ip_coll.params().metric, DistanceMetric::InnerProduct);
        assert_eq!(ip_coll.params().m, 32);
        assert_eq!(ip_coll.params().ef_construction, 400);
    }
}
