// SPDX-License-Identifier: BUSL-1.1

//! Mid-execution [`DeadlineCheck`] tests for KV scan, spatial scan, aggregate,
//! grouping sets, joins, and FTS score scan.
//!
//! Each test calls the handler directly (bypassing the core loop's
//! pre-execution deadline gate) with a past-deadline task under
//! `Admission::Admitted` (must return `ErrorCode::DeadlineExceeded`) and
//! `Admission::Exempt(ExemptReason::AlreadyOrdered)` (must succeed).

use std::collections::HashMap;
use std::time::{Duration, Instant};

use nodedb_physical::physical_plan::{AggregateSpec, GroupKeySpec, SpatialPredicate};
use nodedb_types::geometry::{Geometry, SridGeometry};
use nodedb_types::{StorageKey, Surrogate, SystemTimeScope, Value};

use crate::bridge::envelope::{Admission, ErrorCode, ExemptReason, Response, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::aggregate::AggregateOverDocsParams;
use crate::data::executor::handlers::grouping_sets_exec::{
    GroupingSetsParams, execute_grouping_sets,
};
use crate::data::executor::handlers::join::{
    HashJoinParams, JoinParams, NestedLoopJoinParams, SortMergeJoinParams,
};
use crate::data::executor::handlers::kv::KvScanHandlerParams;
use crate::data::executor::handlers::spatial::SpatialScanParams;
use crate::data::executor::handlers::text_search_scan::ScoreScanParams;
use crate::data::executor::task::ExecutionTask;
use crate::engine::kv::test_support::row_surrogate;
use crate::engine::kv::{KvPutParams, current_ms};
use crate::engine::spatial::RTreeEntry;
use crate::types::{DatabaseId, TenantId};
use crate::util::fnv1a_hash;

fn past_deadline_task(admission: Admission) -> ExecutionTask {
    let mut task = make_default_task();
    task.request.deadline = Instant::now() - Duration::from_secs(1);
    task.request.admission = admission;
    task
}

fn assert_deadline_exceeded(resp: &Response, label: &str) {
    assert_eq!(resp.status, Status::Error, "{label}: expected Error status");
    assert_eq!(
        resp.error_code.as_deref(),
        Some(&ErrorCode::DeadlineExceeded),
        "{label}: expected DeadlineExceeded"
    );
}

fn insert_sparse_json(
    core: &mut CoreLoop,
    collection: &str,
    surrogate: Surrogate,
    doc: &serde_json::Value,
) -> String {
    let key = StorageKey::for_surrogate(surrogate);
    let doc_id = key.to_string();
    let msgpack = nodedb_types::json_to_msgpack(doc).expect("encode doc");
    core.sparse
        .put(0, 1, collection, &key, &msgpack, core.bitemporal_ordinal())
        .expect("sparse put");
    doc_id
}

#[test]
fn kv_scan_respects_deadline() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let row = Value::Object(HashMap::from([("v".to_string(), Value::Integer(1))]));
    let body = nodedb_types::value_to_msgpack(&row).expect("encode row");
    core.kv_engine
        .put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "kv_dl",
            key: b"k1",
            value: &body,
            ttl_ms: 0,
            now_ms: current_ms(),
            surrogate: row_surrogate(b"k1"),
        })
        .expect("kv put");

    let run = |task: &ExecutionTask| {
        core.execute_kv_scan(
            task,
            KvScanHandlerParams {
                did: 0,
                tid: 1,
                collection: "kv_dl",
                cursor: &[],
                count: 100,
                match_pattern: None,
                rls_filters: &[],
                filters: &[],
                projection: &[],
                computed_columns_bytes: &[],
                sort_keys: &[],
                surrogate_ceiling: None,
                system_time: SystemTimeScope::Current,
                sync_envelopes: false,
                include_cursor: false,
            },
        )
    };

    assert_deadline_exceeded(
        &run(&past_deadline_task(Admission::Admitted)),
        "kv_scan admitted",
    );
    assert_eq!(
        run(&past_deadline_task(Admission::Exempt(
            ExemptReason::AlreadyOrdered
        )))
        .status,
        Status::Ok,
        "kv_scan exempt must succeed"
    );
}

#[test]
fn spatial_full_and_rtree_scans_respect_deadline() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let query_geom = SridGeometry::wgs84(Geometry::point(0.0, 0.0));
    let point_doc = serde_json::json!({ "loc": { "type": "Point", "coordinates": [0.0, 0.0] } });

    let run_spatial = |core: &mut CoreLoop, collection: &str, admission: Admission| {
        let task = past_deadline_task(admission);
        core.execute_spatial_scan(SpatialScanParams {
            task: &task,
            tid: 1,
            collection,
            field: "loc",
            predicate: &SpatialPredicate::DWithin,
            query_geometry: &query_geom,
            distance_meters: 100_000.0,
            attribute_filters: &[],
            limit: 100,
            projection: &[],
            rls_filters: &[],
            prefilter: None,
            system_time: SystemTimeScope::Current,
        })
    };

    // 1. Full scan (no R-tree index).
    insert_sparse_json(&mut core, "geo_full", Surrogate(1), &point_doc);
    assert_deadline_exceeded(
        &run_spatial(&mut core, "geo_full", Admission::Admitted),
        "spatial full scan admitted",
    );
    assert_eq!(
        run_spatial(
            &mut core,
            "geo_full",
            Admission::Exempt(ExemptReason::AlreadyOrdered)
        )
        .status,
        Status::Ok,
        "spatial full scan exempt"
    );

    // 2. R-tree indexed scan.
    let doc_id = insert_sparse_json(&mut core, "geo_rtree", Surrogate(2), &point_doc);
    let geom = Geometry::point(0.0, 0.0);
    let bbox = nodedb_types::bbox::geometry_bbox(&geom);
    let db_id = DatabaseId::DEFAULT;
    let tid_id = TenantId::new(1);
    let spatial_key = (db_id, tid_id, "geo_rtree".to_string(), "loc".to_string());
    let entry_id = fnv1a_hash(doc_id.as_bytes());
    let memory = nodedb_mem::ScopedMemory::new(
        core.governor.clone(),
        db_id,
        tid_id,
        nodedb_mem::EngineId::Spatial,
    );
    let rtree = core.spatial_indexes.entry(spatial_key).or_insert_with(|| {
        crate::engine::spatial::RTree::new(memory, crate::engine::spatial::TreeSrid::WGS84)
    });
    rtree.insert(RTreeEntry { id: entry_id, bbox });
    core.spatial_doc_map.insert(
        (
            db_id,
            tid_id,
            "geo_rtree".to_string(),
            "loc".to_string(),
            entry_id,
        ),
        doc_id,
    );

    assert_deadline_exceeded(
        &run_spatial(&mut core, "geo_rtree", Admission::Admitted),
        "spatial rtree scan admitted",
    );
    assert_eq!(
        run_spatial(
            &mut core,
            "geo_rtree",
            Admission::Exempt(ExemptReason::AlreadyOrdered)
        )
        .status,
        Status::Ok,
        "spatial rtree scan exempt"
    );
}

#[test]
fn aggregate_and_grouping_sets_respect_deadline() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let row = nodedb_types::json_to_msgpack(&serde_json::json!({ "g": "a", "v": 1 }))
        .expect("encode row");
    let docs = vec![("1".to_string(), row)];
    let group_by = vec![GroupKeySpec::column("g")];
    let aggregates = vec![AggregateSpec {
        function: "count".to_string(),
        alias: "count(*)".to_string(),
        user_alias: None,
        field: "*".to_string(),
        expr: None,
        param: None,
    }];

    let run_agg = |core: &mut CoreLoop, admission: Admission| {
        let task = past_deadline_task(admission);
        core.aggregate_over_docs(AggregateOverDocsParams {
            task: &task,
            collection: "agg_dl",
            cache_tid: None,
            docs: docs.clone(),
            group_by: &group_by,
            aggregates: &aggregates,
            filters: &[],
            rls_filters: &[],
            having: &[],
            limit: 100,
            sub_group_by: &[],
            sub_aggregates: &[],
            sort_keys: &[],
        })
    };

    assert_deadline_exceeded(
        &run_agg(&mut core, Admission::Admitted),
        "aggregate_over_docs admitted",
    );
    assert_eq!(
        run_agg(&mut core, Admission::Exempt(ExemptReason::AlreadyOrdered)).status,
        Status::Ok,
        "aggregate_over_docs exempt"
    );

    let sets = vec![vec![0u32], vec![]];
    let run_gs = |admission: Admission| {
        let task = past_deadline_task(admission);
        execute_grouping_sets(
            &core,
            GroupingSetsParams {
                task: &task,
                docs: docs.clone(),
                group_by: &group_by,
                aggregates: &aggregates,
                filters: &[],
                rls_filters: &[],
                having: &[],
                limit: 100,
                grouping_sets: &sets,
                sort_keys: &[],
            },
        )
    };

    assert_deadline_exceeded(&run_gs(Admission::Admitted), "grouping_sets admitted");
    assert_eq!(
        run_gs(Admission::Exempt(ExemptReason::AlreadyOrdered)).status,
        Status::Ok,
        "grouping_sets exempt"
    );
}

#[test]
fn joins_respect_deadline() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    insert_sparse_json(
        &mut core,
        "join_l",
        Surrogate(1),
        &serde_json::json!({ "k": 1, "lv": "a" }),
    );
    insert_sparse_json(
        &mut core,
        "join_r",
        Surrogate(2),
        &serde_json::json!({ "k": 1, "rv": "b" }),
    );
    let current = SystemTimeScope::Current;
    let on = vec![("k".to_string(), "k".to_string())];
    let admitted = past_deadline_task(Admission::Admitted);
    let exempt = past_deadline_task(Admission::Exempt(ExemptReason::AlreadyOrdered));

    let run_nl = |core: &mut CoreLoop, task: &ExecutionTask| {
        core.execute_nested_loop_join(NestedLoopJoinParams {
            task,
            tid: 1,
            left_collection: "join_l",
            right_collection: "join_r",
            condition: &[],
            join_type: "inner",
            limit: 100,
            left_rls_filters: &[],
            right_rls_filters: &[],
            left_input: None,
            right_input: None,
            system_time: &current,
        })
    };
    assert_deadline_exceeded(&run_nl(&mut core, &admitted), "nested_loop_join admitted");
    assert_eq!(
        run_nl(&mut core, &exempt).status,
        Status::Ok,
        "nested_loop_join exempt"
    );

    let run_hash = |core: &mut CoreLoop, task: &ExecutionTask| {
        core.execute_hash_join(HashJoinParams {
            join: JoinParams {
                task,
                on: &on,
                join_type: "inner",
                limit: 100,
                projection: &[],
                computed_projection_bytes: &[],
                join_filter_bytes: &[],
                post_filter_bytes: &[],
            },
            tid: 1,
            left_collection: "join_l",
            right_collection: "join_r",
            left_alias: None,
            right_alias: None,
            left_input: None,
            right_input: None,
            left_bitmap: None,
            right_bitmap: None,
            left_rls_filters: &[],
            right_rls_filters: &[],
            left_scan_filters: &[],
            right_scan_filters: &[],
        })
    };
    assert_deadline_exceeded(&run_hash(&mut core, &admitted), "hash_join admitted");
    assert_eq!(
        run_hash(&mut core, &exempt).status,
        Status::Ok,
        "hash_join exempt"
    );

    let run_sm = |core: &mut CoreLoop, task: &ExecutionTask| {
        core.execute_sort_merge_join(SortMergeJoinParams {
            task,
            tid: 1,
            left_collection: "join_l",
            right_collection: "join_r",
            on: &on,
            join_type: "inner",
            limit: 100,
            pre_sorted: false,
            left_rls_filters: &[],
            right_rls_filters: &[],
            left_input: None,
            right_input: None,
            system_time: &current,
        })
    };
    assert_deadline_exceeded(&run_sm(&mut core, &admitted), "sort_merge_join admitted");
    assert_eq!(
        run_sm(&mut core, &exempt).status,
        Status::Ok,
        "sort_merge_join exempt"
    );
}

#[test]
fn fts_score_scan_respects_deadline() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    insert_sparse_json(
        &mut core,
        "fts_dl",
        Surrogate(1),
        &serde_json::json!({ "body": "hello world" }),
    );

    let run = |admission: Admission| {
        let task = past_deadline_task(admission);
        core.execute_bm25_score_scan(
            &task,
            ScoreScanParams {
                tid: 1,
                collection: "fts_dl",
                filters: &[],
                rls_filters: &[],
                scores: &[],
                bound: None,
                system_time: SystemTimeScope::Current,
            },
        )
    };

    assert_deadline_exceeded(&run(Admission::Admitted), "bm25_score_scan admitted");
    assert_eq!(
        run(Admission::Exempt(ExemptReason::AlreadyOrdered)).status,
        Status::Ok,
        "bm25_score_scan exempt"
    );
}
