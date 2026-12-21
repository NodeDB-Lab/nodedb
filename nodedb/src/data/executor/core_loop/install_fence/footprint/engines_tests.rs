use nodedb_physical::physical_plan::{ColumnarInsertIntent, PhysicalPlan};
use nodedb_types::{RlsWriteCheck, Surrogate};

use super::super::keys::tests::{coll, graph, key, scope, write};
use super::*;

fn class(plan: PhysicalPlan) -> Footprint {
    plan_footprint(&plan, &scope())
}

fn provenance() -> Option<SyncProvenance> {
    Some(SyncProvenance {
        producer_id: 1,
        epoch: 1,
        stream_id: 1,
        seq: 1,
    })
}

/// The stream key of [`provenance`].
fn stream() -> crate::data::executor::core_loop::install_fence::FenceKey {
    crate::data::executor::core_loop::install_fence::FenceKey::SyncStream {
        producer_id: 1,
        stream_id: 1,
    }
}

fn vector_insert(provenance: Option<SyncProvenance>) -> PhysicalPlan {
    PhysicalPlan::Vector(VectorOp::Insert {
        collection: coll("v"),
        vector: vec![0.0],
        dim: 1,
        field_name: "emb".into(),
        surrogate: Surrogate::new(1),
        pk_bytes: None,
        provenance,
    })
}

#[test]
fn a_vector_insert_keys_its_collection_and_a_sync_frame_its_stream() {
    assert_eq!(class(vector_insert(None)), write(vec![key("v")]));
    assert_eq!(
        class(vector_insert(provenance())),
        write(vec![key("v"), stream()])
    );
}

#[test]
fn a_vector_stats_read_is_a_read_of_its_collection() {
    let stats = PhysicalPlan::Vector(VectorOp::QueryStats {
        collection: coll("v"),
        field_name: "emb".into(),
    });
    assert_eq!(class(stats), Footprint::Keys(vec![key("v")]));
}

#[test]
fn text_writes_key_their_collection() {
    let index = PhysicalPlan::Text(TextOp::FtsIndexDoc {
        collection: coll("t"),
        surrogate: Surrogate::new(1),
        fields: Vec::new(),
        provenance: None,
    });
    assert_eq!(class(index), write(vec![key("t")]));
    let config = PhysicalPlan::Text(TextOp::SetTextConfig {
        collection: coll("t"),
        analyzer_name: None,
        fuzzy_default: None,
    });
    assert_eq!(class(config), write(vec![key("t")]));
    let delete = PhysicalPlan::Text(TextOp::FtsDeleteDoc {
        collection: coll("t"),
        surrogate: None,
        provenance: provenance(),
    });
    assert_eq!(class(delete), write(vec![key("t"), stream()]));
}

#[test]
fn a_triple_search_reads_its_collection_and_the_graph() {
    let search = PhysicalPlan::Text(TextOp::HybridSearchTriple {
        collection: coll("t"),
        vector_field: "emb".into(),
        query_vector: Vec::new(),
        text_field: None,
        query_text: String::new(),
        filters: Vec::new(),
        graph_seed_id: "n".into(),
        graph_depth: 1,
        graph_edge_label: None,
        top_k: 1,
        ef_search: 1,
        mode: nodedb_types::text_search::QueryMode::default(),
        fuzzy: false,
        rrf_k: (1.0, 1.0, 1.0),
        filter_bitmap: None,
        rls_filters: Vec::new(),
        score_alias: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    assert_eq!(class(search), Footprint::Keys(vec![key("t"), graph()]));
}

#[test]
fn a_columnar_insert_keys_its_collection() {
    let insert = PhysicalPlan::Columnar(ColumnarOp::Insert {
        collection: coll("c"),
        payload: Vec::new(),
        format: "msgpack".into(),
        intent: ColumnarInsertIntent::Insert,
        on_conflict_updates: Vec::new(),
        surrogates: Vec::new(),
        schema_bytes: Vec::new(),
        provenance: None,
        wal_lsn: None,
        system_from: None,
        restored_versions: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
    });
    assert_eq!(class(insert), write(vec![key("c")]));
}

#[test]
fn a_columnar_page_read_is_a_read_of_its_collection() {
    let page = PhysicalPlan::Columnar(ColumnarOp::MaterializeScan {
        collection: coll("c"),
        cursor: Vec::new(),
        count: 1,
        system_as_of_ms: None,
    });
    assert_eq!(class(page), Footprint::Keys(vec![key("c")]));
}

#[test]
fn timeseries_writes_and_aggregate_reads_key_their_collection() {
    let truncate = PhysicalPlan::Timeseries(TimeseriesOp::Truncate {
        collection: coll("ts"),
        restart_identity: false,
    });
    assert_eq!(class(truncate), write(vec![key("ts")]));
    let aggregate = PhysicalPlan::Timeseries(TimeseriesOp::ReadAggregate {
        collection: coll("ts"),
        aggregate: "ts_1m".into(),
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    assert_eq!(class(aggregate), write(vec![key("ts")]));
    let ingest = PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
        collection: coll("ts"),
        payload: Vec::new(),
        format: "ilp".into(),
        wal_lsn: None,
        surrogates: Vec::new(),
        provenance: None,
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
    });
    assert_eq!(class(ingest), write(vec![key("ts")]));
}

#[test]
fn a_spatial_delete_keys_its_collection() {
    let delete = PhysicalPlan::Spatial(SpatialOp::Delete {
        collection: coll("s"),
        field: "geom".into(),
        surrogate: None,
        provenance: None,
    });
    assert_eq!(class(delete), write(vec![key("s")]));
}
