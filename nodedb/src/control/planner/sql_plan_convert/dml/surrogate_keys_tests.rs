use nodedb_sql::types::{
    CtePlan, EngineType, InsertPlan, SqlPlan, SqlValue, TimeseriesIngestPlan, WriteRoute,
};

use super::plan_key_batches;
use crate::control::planner::sql_plan_convert::{ConvertContext, PlanningPurpose};

fn ctx() -> ConvertContext {
    ConvertContext {
        purpose: PlanningPurpose::Execute,
        retention_registry: None,
        array_catalog: None,
        credentials: None,
        surrogate_assigner: crate::control::planner::sql_plan_convert::test_support::test_assigner(
        ),
        bitemporal_retention_registry: None,
        max_vector_dim: 0,
        force_shuffle_join: false,
        shuffle_num_parts: 0,
        force_shuffle_agg: false,
        shuffle_agg_num_parts: 0,
        broadcast_threshold_bytes: 8 * 1024 * 1024,
        shuffle_agg_threshold: 10_000,
        prefetched: Default::default(),
        reads_txn_snapshot: false,
        database_id: crate::types::DatabaseId::DEFAULT,
        tenant_id: crate::types::TenantId::new(0),
    }
}

fn row(id: Option<&str>) -> Vec<(String, SqlValue)> {
    let mut row = vec![("name".to_string(), SqlValue::String("n".to_string()))];
    if let Some(id) = id {
        row.push(("id".to_string(), SqlValue::String(id.to_string())));
    }
    row
}

fn insert(collection: &str, primary_key: &str, rows: Vec<Vec<(String, SqlValue)>>) -> SqlPlan {
    SqlPlan::Insert(InsertPlan {
        returning: None,
        collection: collection.to_string(),
        engine: EngineType::DocumentSchemaless,
        route: WriteRoute::Document,
        valid_time: vec![None; rows.len()],
        rows,
        volatile_defaults: false,
        if_absent: false,
        column_schema: Vec::new(),
        primary_key: Some(primary_key.to_string()),
    })
}

fn keys(pks: &[Vec<u8>]) -> Vec<&[u8]> {
    pks.iter().map(Vec::as_slice).collect()
}

#[test]
fn insert_binds_named_keys_and_counts_fresh_rows() {
    let ctx = ctx();
    let plans = vec![insert(
        "users",
        "id",
        vec![row(Some("a")), row(Some("b")), row(None)],
    )];
    let batches = plan_key_batches(&plans, &ctx);
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].collection, "users");
    assert_eq!(keys(&batches[0].pks), vec![&b"a"[..], &b"b"[..]]);
    assert!(batches[0].binds);
    assert_eq!(batches[0].fresh, 1);
}

#[test]
fn auto_rowid_insert_draws_one_fresh_identity_per_row() {
    let ctx = ctx();
    let plans = vec![insert("events", "_rowid", vec![row(Some("a")), row(None)])];
    let batches = plan_key_batches(&plans, &ctx);
    assert_eq!(batches.len(), 1);
    assert!(batches[0].pks.is_empty());
    assert_eq!(batches[0].fresh, 2);
}

#[test]
fn document_delete_reads_and_kv_update_binds() {
    let ctx = ctx();
    let plans = vec![
        SqlPlan::Delete {
            returning: None,
            collection: "users".to_string(),
            engine: EngineType::DocumentSchemaless,
            filters: Vec::new(),
            target_keys: vec![SqlValue::String("x".to_string())],
            selection_query: None,
            limit: None,
        },
        SqlPlan::Update {
            collection: "cache".to_string(),
            engine: EngineType::KeyValue,
            assignments: Vec::new(),
            valid_time: Default::default(),
            filters: Vec::new(),
            target_keys: vec![SqlValue::String("k".to_string())],
            returning: None,
            volatile_defaults: false,
            selection_query: None,
        },
        SqlPlan::Delete {
            returning: None,
            collection: "cache".to_string(),
            engine: EngineType::KeyValue,
            filters: Vec::new(),
            target_keys: vec![SqlValue::String("k".to_string())],
            selection_query: None,
            limit: None,
        },
    ];
    let batches = plan_key_batches(&plans, &ctx);
    assert_eq!(batches.len(), 2);
    assert_eq!(batches[0].collection, "users");
    assert!(!batches[0].binds);
    assert_eq!(keys(&batches[0].pks), vec![&b"x"[..]]);
    assert_eq!(batches[1].collection, "cache");
    assert!(batches[1].binds);
    assert_eq!(batches[1].pks.len(), 1);
}

#[test]
fn cte_outer_write_is_collected() {
    let ctx = ctx();
    let plans = vec![SqlPlan::Cte(CtePlan {
        definitions: Vec::new(),
        outer: Box::new(insert("users", "id", vec![row(Some("c"))])),
    })];
    let batches = plan_key_batches(&plans, &ctx);
    assert_eq!(batches.len(), 1);
    assert_eq!(keys(&batches[0].pks), vec![&b"c"[..]]);
}

#[test]
fn document_point_read_inside_a_union_is_collected() {
    let ctx = ctx();
    let point_get = |key: &str| SqlPlan::PointGet {
        collection: "users".to_string(),
        alias: None,
        engine: EngineType::DocumentStrict,
        key_column: "id".to_string(),
        key_value: SqlValue::String(key.to_string()),
        projection: Vec::new(),
    };
    let plans = vec![SqlPlan::Union {
        inputs: vec![point_get("p"), point_get("q")],
        distinct: false,
    }];
    let batches = plan_key_batches(&plans, &ctx);
    assert_eq!(batches.len(), 2);
    assert!(batches.iter().all(|batch| !batch.binds));
    assert_eq!(keys(&batches[0].pks), vec![&b"p"[..]]);
    assert_eq!(keys(&batches[1].pks), vec![&b"q"[..]]);
}

#[test]
fn a_plan_with_no_keys_yields_no_batch() {
    let ctx = ctx();
    let plans = vec![insert("users", "id", Vec::new())];
    assert!(plan_key_batches(&plans, &ctx).is_empty());
}

#[test]
fn timeseries_ingest_draws_one_fresh_identity_per_row() {
    let ctx = ctx();
    let plans = vec![SqlPlan::TimeseriesIngest(TimeseriesIngestPlan {
        returning: None,
        collection: "metrics".to_string(),
        rows: vec![Vec::new(), Vec::new(), Vec::new()],
        valid_time: vec![None; 3],
        volatile_defaults: false,
    })];
    let batches = plan_key_batches(&plans, &ctx);
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].collection, "metrics");
    assert!(batches[0].pks.is_empty());
    assert_eq!(batches[0].fresh, 3);
}
