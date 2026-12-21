use super::SpatialScanParams;
use crate::bridge::envelope::{PhysicalPlan, Priority, Request, Status};
use crate::data::executor::task::ExecutionTask;
use crate::engine::spatial::RTreeEntry;
use crate::types::{DatabaseId, ReadConsistency, RequestId, TenantId, TraceId, VShardId};
use crate::util::fnv1a_hash;
use nodedb_bridge::buffer::RingBuffer;
use nodedb_physical::physical_plan::SpatialOp;
use nodedb_types::{Surrogate, SurrogateBitmap};
use std::time::{Duration, Instant};

fn make_core() -> (
    crate::data::executor::core_loop::CoreLoop,
    nodedb_bridge::buffer::Consumer<crate::bridge::dispatch::BridgeResponse>,
    tempfile::TempDir,
) {
    let dir = tempfile::tempdir().unwrap();
    let (req_tx, req_rx) = RingBuffer::channel::<crate::bridge::dispatch::BridgeRequest>(64);
    let (resp_tx, resp_rx) = RingBuffer::channel::<crate::bridge::dispatch::BridgeResponse>(64);
    drop(req_tx);
    let core = crate::data::executor::core_loop::CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            req_rx,
            resp_tx,
            dir.path(),
            std::sync::Arc::new(nodedb_types::OrdinalClock::new()),
            crate::data::executor::core_loop::test_governor(),
        ),
    )
    .unwrap();
    (core, resp_rx, dir)
}

fn make_task(plan: PhysicalPlan) -> ExecutionTask {
    ExecutionTask::new(Request {
        request_id: RequestId::new(1),
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        vshard_id: VShardId::new(0),
        stream: crate::bridge::envelope::RequestStream::Internal,
        plan,
        deadline: Instant::now() + Duration::from_secs(5),
        priority: Priority::Normal,
        trace_id: TraceId::ZERO,
        consistency: ReadConsistency::Strong,
        idempotency_key: None,
        event_source: crate::event::EventSource::User,
        user_roles: Vec::new(),
        user_id: None,
        statement_digest: None,
        txn_id: None,
        wal_lsn: None,
        resolved_now_ms: None,
        commit_hlc: None,
        system_ordinal: None,
        config_pins: None,
        admission: crate::bridge::envelope::Admission::Exempt(
            crate::bridge::envelope::ExemptReason::Read,
        ),
    })
}

/// Insert a document directly into sparse storage and the R-tree.
/// Returns the hex doc_id.
fn insert_spatial_doc(
    core: &mut crate::data::executor::core_loop::CoreLoop,
    tid: u64,
    collection: &str,
    field: &str,
    surrogate: Surrogate,
    lng: f64,
    lat: f64,
) -> String {
    let storage_key = nodedb_types::StorageKey::for_surrogate(surrogate);
    let doc_id = storage_key.to_string();

    // Build a minimal msgpack document with a GeoJSON Point field.
    let geojson = serde_json::json!({
        field: { "type": "Point", "coordinates": [lng, lat] },
        "id": &doc_id
    });
    let msgpack = nodedb_types::json_to_msgpack(&geojson).unwrap();

    core.sparse
        .put(
            0,
            tid,
            collection,
            &storage_key,
            &msgpack,
            core.bitemporal_ordinal(),
        )
        .unwrap();

    // Manually populate the R-tree and the doc-map.
    let geom: nodedb_types::geometry::Geometry =
        serde_json::from_value(serde_json::json!({"type":"Point","coordinates":[lng,lat]}))
            .unwrap();
    let bbox = nodedb_types::bbox::geometry_bbox(&geom);
    let db_id = DatabaseId::DEFAULT;
    let tid_id = TenantId::new(tid);
    let spatial_key = (db_id, tid_id, collection.to_string(), field.to_string());
    let entry_id = fnv1a_hash(doc_id.as_bytes());
    let memory = nodedb_mem::ScopedMemory::new(
        core.governor.clone(),
        db_id,
        tid_id,
        nodedb_mem::EngineId::Spatial,
    );
    let rtree = core
        .spatial_indexes
        .entry(spatial_key.clone())
        .or_insert_with(|| {
            crate::engine::spatial::RTree::new(memory, crate::engine::spatial::TreeSrid::WGS84)
        });
    rtree.insert(RTreeEntry { id: entry_id, bbox });
    core.spatial_doc_map.insert(
        (
            db_id,
            tid_id,
            collection.to_string(),
            field.to_string(),
            entry_id,
        ),
        doc_id.clone(),
    );

    doc_id
}

/// GeoJSON Point query centred on (0.0, 0.0) for DWithin.
fn origin_point() -> nodedb_types::geometry::SridGeometry {
    nodedb_types::geometry::SridGeometry::wgs84(nodedb_types::geometry::Geometry::point(0.0, 0.0))
}

fn dummy_spatial_plan() -> PhysicalPlan {
    PhysicalPlan::Spatial(SpatialOp::Scan {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "places",
        ),
        field: "loc".into(),
        predicate: nodedb_physical::physical_plan::SpatialPredicate::DWithin,
        query_geometry: origin_point(),
        distance_meters: 1_000_000.0,
        attribute_filters: Vec::new(),
        limit: 100,
        projection: Vec::new(),
        rls_filters: Vec::new(),
        prefilter: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    })
}

// Note: the R-tree-branch by-surrogate candidate hydration
// (execute_spatial_scan → sparse.get → sparse_row_to_doc) is covered
// end-to-end by `tests/engine_surface_spatial.rs::
// sql_geometry_insert_into_document_collection_matches_spatial_predicate`,
// which drives a real SQL INSERT + ST_DWithin. That test went FAIL→PASS
// across the read-path fix, so it genuinely exercises the R-tree branch.
// An isolated `make_core` unit test cannot faithfully reproduce the full
// write+register+scan setup (surrogate allocation / collection
// registration the hydrate/decode path depends on), so the e2e test is
// the authoritative coverage here.

#[test]
fn empty_prefilter_returns_nothing() {
    let (mut core, _resp_rx, _dir) = make_core();
    let tid = 1u64;
    let collection = "geo";
    let field = "loc";

    insert_spatial_doc(&mut core, tid, collection, field, Surrogate(10), 0.0, 0.0);

    let task = make_task(dummy_spatial_plan());
    let empty_bitmap = SurrogateBitmap::new();

    let resp = core.execute_spatial_scan(SpatialScanParams {
        task: &task,
        tid,
        collection,
        field,
        predicate: &nodedb_physical::physical_plan::SpatialPredicate::DWithin,
        query_geometry: &origin_point(),
        distance_meters: 1_000_000.0,
        attribute_filters: &[],
        limit: 100,
        projection: &[],
        rls_filters: &[],
        prefilter: Some(&empty_bitmap),
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    assert_eq!(resp.status, Status::Ok);
    let decoded: Vec<nodedb_types::Value> =
        zerompk::from_msgpack(resp.payload.as_bytes()).unwrap_or_default();
    assert!(decoded.is_empty(), "empty prefilter must return no results");
}

/// A query in an SRID other than the index's is refused before the scan.
#[test]
fn query_in_another_srid_is_refused() {
    let (mut core, _resp_rx, _dir) = make_core();
    let tid = 1u64;
    insert_spatial_doc(&mut core, tid, "geo", "loc", Surrogate(10), 0.0, 0.0);

    let query = nodedb_types::geometry::SridGeometry::new(
        nodedb_types::geometry::Srid::new(32648).expect("srid"),
        nodedb_types::geometry::Geometry::point(500_000.0, 0.0),
    );
    let task = make_task(dummy_spatial_plan());
    let resp = core.execute_spatial_scan(SpatialScanParams {
        task: &task,
        tid,
        collection: "geo",
        field: "loc",
        predicate: &nodedb_physical::physical_plan::SpatialPredicate::DWithin,
        query_geometry: &query,
        distance_meters: 1_000.0,
        attribute_filters: &[],
        limit: 100,
        projection: &[],
        rls_filters: &[],
        prefilter: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    assert_eq!(resp.status, Status::Error);
}
