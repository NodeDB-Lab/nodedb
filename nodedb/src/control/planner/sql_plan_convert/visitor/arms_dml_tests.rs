use nodedb_physical::physical_plan::{ColumnarOp, TimeseriesOp};
use nodedb_sql::types::{
    EngineType, SqlExpr, SqlPlan, SqlValue, TimeseriesIngestPlan, ValidInterval,
    ValidIntervalAssign,
};
use nodedb_types::Value;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::planner::sql_plan_convert::{
    ConvertContext, PlanningPurpose, convert, convert_bound, test_support,
};
use crate::types::{DatabaseId, TenantId};

const TENANT: TenantId = TenantId::new(0);

fn ctx() -> ConvertContext {
    ConvertContext {
        purpose: PlanningPurpose::Execute,
        retention_registry: None,
        array_catalog: None,
        credentials: None,
        surrogate_assigner: test_support::test_assigner(),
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
        database_id: DatabaseId::DEFAULT,
        tenant_id: TENANT,
    }
}

/// A columnar UPDATE that sets one bound writes only that bound back as
/// an assignment the columnar update reads.
#[test]
fn a_columnar_update_writes_its_valid_time_bound_back() {
    let plan = SqlPlan::Update {
        collection: "m".into(),
        engine: EngineType::Columnar,
        assignments: vec![("v".into(), SqlExpr::Literal(SqlValue::Int(1)))],
        valid_time: ValidIntervalAssign {
            from_ms: Some(10),
            until_ms: None,
        },
        filters: Vec::new(),
        target_keys: Vec::new(),
        returning: None,
        volatile_defaults: false,
        selection_query: None,
    };
    let tasks = convert(&[plan], TENANT, &ctx()).expect("converts");
    match &tasks[0].plan {
        PhysicalPlan::Columnar(ColumnarOp::Update { updates, .. }) => {
            let names: Vec<&str> = updates.iter().map(|(name, _)| name.as_str()).collect();
            assert_eq!(names, ["v", "_ts_valid_from"]);
        }
        other => panic!("expected a columnar update, got {other:?}"),
    }
}

/// Each ingested row gets its own interval back as row cells, and a row
/// without one gets none.
#[tokio::test]
async fn a_timeseries_ingest_writes_each_row_interval_back() {
    let plan = SqlPlan::TimeseriesIngest(TimeseriesIngestPlan {
        returning: None,
        collection: "metrics".into(),
        rows: vec![
            vec![("v".into(), SqlValue::Int(1))],
            vec![("v".into(), SqlValue::Int(2))],
        ],
        valid_time: vec![
            Some(ValidInterval {
                from_ms: 10,
                until_ms: Some(20),
            }),
            None,
        ],
        volatile_defaults: false,
    });
    let mut ctx = ctx();
    let tasks = convert_bound(&[plan], TENANT, &mut ctx)
        .await
        .expect("converts");
    let PhysicalPlan::Timeseries(TimeseriesOp::Ingest { payload, .. }) = &tasks[0].plan else {
        panic!("expected a timeseries ingest, got {:?}", tasks[0].plan);
    };
    let Ok(Value::Array(rows)) = nodedb_types::value_from_msgpack(payload) else {
        panic!("the payload is a msgpack array of rows");
    };
    let cell = |row: &Value, name: &str| match row {
        Value::Object(map) => map.get(name).cloned(),
        other => panic!("expected a row object, got {other:?}"),
    };
    assert_eq!(cell(&rows[0], "_ts_valid_from"), Some(Value::Integer(10)));
    assert_eq!(cell(&rows[0], "_ts_valid_until"), Some(Value::Integer(20)));
    assert_eq!(cell(&rows[1], "_ts_valid_from"), None);
    assert_eq!(cell(&rows[1], "_ts_valid_until"), None);
}
