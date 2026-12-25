//! The usage summary counts a dispatch by what its plan does, for every
//! engine of the plan enum.

use nodedb_array::types::ArrayId;
use nodedb_physical::physical_plan::{
    ArrayOp, ClusterArrayOp, ClusterEventOp, ColumnarOp, CrdtOp, DocumentOp, GraphOp, KvOp, MetaOp,
    PartitionsAction, QueryOp, SpatialOp, SpatialPredicate, TextOp, TimeseriesOp, VectorOp,
};
use nodedb_types::geometry::{Geometry, SridGeometry};
use nodedb_types::{QualifiedCollection, SystemTimeScope};

use crate::control::security::metering::counter::UsageCounter;
use crate::control::security::metering::store::{TenantUsageSummary, UsageStore};
use crate::types::{DatabaseId, TenantId};

use super::*;

const TENANT: u64 = 1;

fn coll() -> QualifiedCollection {
    QualifiedCollection::new(DatabaseId::DEFAULT, "widgets")
}

fn array_id() -> ArrayId {
    ArrayId::new(TenantId::new(TENANT), "widgets")
}

fn kv_truncate() -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::Truncate {
        collection: coll(),
        restart_identity: false,
    })
}

/// One read plan per plan variant.
fn read_plans() -> Vec<PhysicalPlan> {
    vec![
        PhysicalPlan::Vector(VectorOp::QueryStats {
            collection: coll(),
            field_name: "embedding".into(),
        }),
        PhysicalPlan::Graph(GraphOp::Stats {
            collection: Some(coll()),
            as_of: None,
        }),
        PhysicalPlan::Document(DocumentOp::EstimateCount {
            collection: coll(),
            field: "status".into(),
        }),
        PhysicalPlan::Kv(KvOp::Get {
            collection: coll(),
            key: Vec::new(),
            rls_filters: Vec::new(),
            surrogate_ceiling: None,
            system_time: SystemTimeScope::Current,
        }),
        PhysicalPlan::Text(TextOp::BM25ScoreScan {
            collection: coll(),
            filters: Vec::new(),
            rls_filters: Vec::new(),
            scores: Vec::new(),
            bound: None,
            system_time: SystemTimeScope::Current,
        }),
        PhysicalPlan::Columnar(ColumnarOp::Scan {
            collection: coll(),
            projection: Vec::new(),
            limit: Some(10),
            filters: Vec::new(),
            rls_filters: Vec::new(),
            sort_keys: Vec::new(),
            system_time: SystemTimeScope::Current,
            valid_at_ms: None,
            prefilter: None,
            computed_columns: Vec::new(),
        }),
        PhysicalPlan::Timeseries(TimeseriesOp::Partitions {
            collection: coll(),
            action: PartitionsAction::List,
        }),
        PhysicalPlan::Spatial(SpatialOp::Scan {
            collection: coll(),
            field: "loc".into(),
            predicate: SpatialPredicate::Intersects,
            query_geometry: SridGeometry::wgs84(Geometry::point(0.0, 0.0)),
            distance_meters: 0.0,
            attribute_filters: Vec::new(),
            limit: Some(10),
            projection: Vec::new(),
            rls_filters: Vec::new(),
            prefilter: None,
            system_time: SystemTimeScope::Current,
        }),
        PhysicalPlan::Crdt(CrdtOp::GetPolicy { collection: coll() }),
        PhysicalPlan::Query(QueryOp::FacetCounts {
            collection: coll(),
            filters: Vec::new(),
            rls_filters: Vec::new(),
            fields: vec!["status".into()],
            limit_per_facet: 10,
            system_time: SystemTimeScope::Current,
        }),
        PhysicalPlan::Meta(MetaOp::VerifyHashChain { collection: coll() }),
        PhysicalPlan::Array(ArrayOp::Slice {
            array_id: array_id(),
            slice_msgpack: Vec::new(),
            attr_projection: Vec::new(),
            limit: Some(10),
            cell_filter: None,
            shard_bucket: None,
            system_time: SystemTimeScope::Current,
            valid_at_ms: None,
            zone_msgpack: Vec::new(),
            physical: false,
        }),
        PhysicalPlan::ClusterArray(ClusterArrayOp::Slice {
            array_id: array_id(),
            slice_msgpack: Vec::new(),
            attr_projection: Vec::new(),
            limit: Some(10),
            slice_tile_keys: Vec::new(),
            prefix_bits: 0,
            system_time: SystemTimeScope::Current,
            valid_at_ms: None,
            zone_msgpack: Vec::new(),
            physical: false,
        }),
        PhysicalPlan::ClusterEvent(ClusterEventOp::MetadataApplied { index: 1 }),
    ]
}

/// One write plan per plan variant. `ClusterEvent` has no write, and the
/// `Query` write is a relational node over a write.
fn write_plans() -> Vec<PhysicalPlan> {
    vec![
        PhysicalPlan::Vector(VectorOp::Delete {
            collection: coll(),
            vector_id: 1,
        }),
        PhysicalPlan::Graph(GraphOp::SetNodeLabels {
            node_id: "n".into(),
            labels: vec!["l".into()],
        }),
        PhysicalPlan::Document(DocumentOp::Truncate {
            collection: coll(),
            restart_identity: false,
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
        }),
        kv_truncate(),
        PhysicalPlan::Text(TextOp::FtsDeleteDoc {
            collection: coll(),
            surrogate: None,
            provenance: None,
        }),
        PhysicalPlan::Columnar(ColumnarOp::Truncate {
            collection: coll(),
            restart_identity: false,
            system_from: None,
            erase_history: false,
            provenance: None,
        }),
        PhysicalPlan::Timeseries(TimeseriesOp::Truncate {
            collection: coll(),
            restart_identity: false,
        }),
        PhysicalPlan::Spatial(SpatialOp::Delete {
            collection: coll(),
            field: "loc".into(),
            surrogate: None,
            provenance: None,
        }),
        PhysicalPlan::Crdt(CrdtOp::DocTruncate {
            collection: coll(),
            restart_identity: false,
            declared_primary_key: None,
        }),
        PhysicalPlan::Query(QueryOp::UnbudgetedScan(Box::new(kv_truncate()))),
        PhysicalPlan::Meta(MetaOp::WalAppend {
            payload: Vec::new(),
        }),
        PhysicalPlan::Array(ArrayOp::Delete {
            array_id: array_id(),
            coords_msgpack: Vec::new(),
            wal_lsn: 0,
            provenance: None,
            vshard_id: 0,
        }),
        PhysicalPlan::ClusterArray(ClusterArrayOp::Delete {
            array_id: array_id(),
            array_id_msgpack: Vec::new(),
            coords: Vec::new(),
            wal_lsn: 0,
            prefix_bits: 0,
        }),
    ]
}

/// The tenant summary after `plan` is metered once: the event takes the way
/// a dispatch's event takes, through the counter's bucket and the store.
fn summary_of(plan: &PhysicalPlan) -> TenantUsageSummary {
    let info = PlanMeteringInfo::extract(plan);
    let counter = UsageCounter::new();
    counter.record(&UsageEvent {
        auth_user_id: "1".into(),
        org_id: String::new(),
        tenant_id: TENANT,
        collection: "widgets".into(),
        engine: engine_tag_str(info.engine).to_string(),
        operation: info.operation.to_string(),
        access: info.access(),
        tokens: 3,
        timestamp_secs: 0,
    });
    let store = UsageStore::new(10);
    store.ingest(counter.drain());
    store.tenant_summary(TENANT).expect("tenant summary")
}

#[test]
fn a_read_plan_of_every_engine_counts_as_a_read() {
    for plan in read_plans() {
        let summary = summary_of(&plan);
        assert_eq!(
            (summary.reads_count, summary.reads_tokens),
            (1, 3),
            "{plan:?}"
        );
        assert_eq!(
            (summary.writes_count, summary.writes_tokens),
            (0, 0),
            "{plan:?}"
        );
    }
}

#[test]
fn a_write_plan_of_every_engine_counts_as_a_write() {
    for plan in write_plans() {
        let summary = summary_of(&plan);
        assert_eq!(
            (summary.reads_count, summary.reads_tokens),
            (0, 0),
            "{plan:?}"
        );
        assert_eq!(
            (summary.writes_count, summary.writes_tokens),
            (1, 3),
            "{plan:?}"
        );
        assert_eq!(summary.vector_searches, 0, "{plan:?}");
        assert_eq!(summary.graph_traversals, 0, "{plan:?}");
    }
}

/// The vector search and graph traversal totals still count their reads.
#[test]
fn a_search_and_a_traversal_count_in_their_own_totals() {
    let vector = PhysicalPlan::Vector(VectorOp::QueryStats {
        collection: coll(),
        field_name: "embedding".into(),
    });
    assert_eq!(summary_of(&vector).vector_searches, 1);
    let graph = PhysicalPlan::Graph(GraphOp::Stats {
        collection: Some(coll()),
        as_of: None,
    });
    assert_eq!(summary_of(&graph).graph_traversals, 1);
}
