use nodedb_types::{DatabaseId, VectorPrimaryConfig, vector_distance::DistanceMetric};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::make_core;
use crate::engine::document::store::CollectionConfig;
use crate::engine::vector::{
    collection::VectorCollection, hnsw::HnswParams, index_config::IndexConfig,
};
use crate::types::TenantId;

#[test]
fn resolve_vector_index_metric_prefers_configured_over_implicit_store() {
    let (mut core, _req_tx, _resp_rx, _dir) = make_core();
    let db = DatabaseId::DEFAULT.as_u64();
    let tid = 1u64;

    // Implicit VectorCollection uses HnswParams::default() (Cosine), yet an
    // unconfigured collection must fall back to L2.
    let implicit_store_key = CoreLoop::vector_index_key(db, tid, "docs", "embedding");
    core.vector_collections.insert(
        implicit_store_key,
        VectorCollection::new(2, HnswParams::default()),
    );
    assert_eq!(
        core.resolve_vector_index_metric(db, tid, "docs", "embedding"),
        DistanceMetric::L2
    );

    // Collection-level IndexConfig governs the default field even when the
    // live store exists under the field-qualified key.
    let bare_key = CoreLoop::vector_index_key(db, tid, "docs", "");
    let mut cos_cfg = IndexConfig::default();
    cos_cfg.hnsw.metric = DistanceMetric::Cosine;
    core.index_configs.insert(bare_key, cos_cfg);
    assert_eq!(
        core.resolve_vector_index_metric(db, tid, "docs", "embedding"),
        DistanceMetric::Cosine
    );

    // Vector-primary metric overrides default-seeded vector_params from
    // vector_direct_index_in.
    let vp_key = CoreLoop::vector_index_key(db, tid, "vp", "vec");
    core.vector_params.insert(vp_key, HnswParams::default());
    let mut vp_doc_cfg = CollectionConfig::new("vp");
    vp_doc_cfg.vector_primary = Some(Box::new(VectorPrimaryConfig {
        vector_field: "vec".into(),
        dim: 3,
        metric: DistanceMetric::L2,
        ..VectorPrimaryConfig::default()
    }));
    core.doc_configs.insert(
        (DatabaseId::DEFAULT, TenantId::new(tid), "vp".into()),
        vp_doc_cfg,
    );
    assert_eq!(
        core.resolve_vector_index_metric(db, tid, "vp", "vec"),
        DistanceMetric::L2
    );
    assert_eq!(
        core.resolve_vector_index_metric(db, tid, "vp", ""),
        DistanceMetric::L2
    );

    // WAL-replayed vector_params (no index_configs) are honored directly.
    let replayed_key = CoreLoop::vector_index_key(db, tid, "replayed", "emb");
    core.vector_params.insert(
        replayed_key,
        HnswParams {
            metric: DistanceMetric::InnerProduct,
            ..HnswParams::default()
        },
    );
    assert_eq!(
        core.resolve_vector_index_metric(db, tid, "replayed", "emb"),
        DistanceMetric::InnerProduct
    );
}
