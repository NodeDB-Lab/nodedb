use super::*;
use crate::bridge::envelope::Status;
use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::columnar_update_prepare::MovedRowSurrogates;
use crate::data::executor::handlers::columnar_write::ColumnarInsertParams;
use crate::data::executor::response_codec::RowsPayload;
use crate::engine::document::store::CollectionConfig;
use nodedb_physical::physical_plan::{
    ColumnarInsertIntent, ReturningColumns, ReturningItem, ReturningSpec,
};
use nodedb_query::scan_filter::FilterOp;
use nodedb_types::RlsWriteCheck;
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};

const COLLECTION: &str = "items_m";

fn seed(core: &mut CoreLoop, task: &ExecutionTask, vals: &[(i64, i64)]) {
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("v", ColumnType::Int64),
    ])
    .expect("schema");
    let schema_bytes = zerompk::to_msgpack_vec(&schema).expect("schema bytes");
    let rows: Vec<Value> = vals
        .iter()
        .map(|(id, v)| {
            Value::Object(std::collections::HashMap::from([
                ("id".to_string(), Value::Integer(*id)),
                ("v".to_string(), Value::Integer(*v)),
            ]))
        })
        .collect();
    let payload = nodedb_types::value_to_msgpack(&Value::Array(rows)).expect("payload");
    let resp = core.execute_columnar_insert(
        task,
        ColumnarInsertParams {
            collection: COLLECTION,
            payload: &payload,
            format: "msgpack",
            intent: ColumnarInsertIntent::Insert,
            on_conflict_updates: &[],
            surrogates: &[],
            schema_bytes: &schema_bytes,
            provenance: None,
            system_from: None,
            restored_versions: &[],
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: &[],
            spatial_undo: None,
        },
    );
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
}

fn eq_filter(field: &str, value: Value) -> Vec<u8> {
    zerompk::to_msgpack_vec(&vec![ScanFilter {
        field: field.to_string(),
        op: FilterOp::Eq,
        value,
        clauses: Vec::new(),
        expr: None,
    }])
    .expect("encode filter")
}

fn ret_star() -> ReturningSpec {
    ReturningSpec {
        columns: ReturningColumns::Star,
        precommit: None,
    }
}

fn ret_cols(names: &[&str]) -> ReturningSpec {
    ReturningSpec {
        columns: ReturningColumns::Named(
            names
                .iter()
                .map(|name| ReturningItem::Column {
                    name: (*name).to_string(),
                    alias: None,
                })
                .collect(),
        ),
        precommit: None,
    }
}

#[test]
fn update_and_delete_returning_emit_post_and_pre_images_and_honor_rls() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let task = make_default_task();
    seed(&mut core, &task, &[(1, 10), (2, 20), (3, 30)]);

    let check = RlsWriteCheck::NoPolicyApplies;
    let ret = ret_star();
    let updates = vec![(
        "v".to_string(),
        UpdateValue::Literal(nodedb_types::value_to_msgpack(&Value::Integer(99)).expect("v")),
    )];
    let upd_filter = eq_filter("id", Value::Integer(1));
    let upd_resp = core.execute_columnar_update(
        &task,
        ColumnarDml {
            collection: COLLECTION,
            filter_bytes: &upd_filter,
            system_from: None,
            rls_write_check: &check,
            returning: Some(&ret),
            rls_filters: &[],
        },
        &updates,
        MovedRowSurrogates::Bound(&[]),
        None,
    );
    assert_eq!(upd_resp.status, Status::Ok, "{:?}", upd_resp.error_code);
    let upd_rows: RowsPayload = zerompk::from_msgpack(upd_resp.payload.as_bytes()).expect("rows");
    assert_eq!(upd_rows.columns, vec!["id", "v"]);
    assert_eq!(upd_rows.rows.len(), 1);
    assert_eq!(upd_rows.rows[0][0].0, Value::Integer(1));
    assert_eq!(upd_rows.rows[0][1].0, Value::Integer(99));

    // DELETE matching id=2 and id=3 with RLS read filter showing only id=3.
    let rls = eq_filter("id", Value::Integer(3));
    let del_named = ret_cols(&["id", "v"]);
    let del_resp = core.execute_columnar_delete(
        &task,
        ColumnarDml {
            collection: COLLECTION,
            filter_bytes: &[],
            system_from: None,
            rls_write_check: &check,
            returning: Some(&del_named),
            rls_filters: &rls,
        },
        None,
        None,
    );
    assert_eq!(del_resp.status, Status::Ok, "{:?}", del_resp.error_code);
    let del_rows: RowsPayload = zerompk::from_msgpack(del_resp.payload.as_bytes()).expect("rows");
    assert_eq!(del_rows.columns, vec!["id", "v"]);
    assert_eq!(del_rows.rows.len(), 1);
    assert_eq!(del_rows.rows[0][0].0, Value::Integer(3));
    assert_eq!(del_rows.rows[0][1].0, Value::Integer(30));

    // No-match returns empty rows with named columns intact.
    let none_resp = core.execute_columnar_delete(
        &task,
        ColumnarDml {
            collection: COLLECTION,
            filter_bytes: &[],
            system_from: None,
            rls_write_check: &check,
            returning: Some(&del_named),
            rls_filters: &[],
        },
        None,
        None,
    );
    assert_eq!(none_resp.status, Status::Ok, "{:?}", none_resp.error_code);
    let none_rows: RowsPayload = zerompk::from_msgpack(none_resp.payload.as_bytes()).expect("rows");
    assert_eq!(none_rows.columns, vec!["id", "v"]);
    assert!(none_rows.rows.is_empty());
}

#[test]
fn registered_empty_collection_returns_zero_rows_without_engine() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let task = make_default_task();
    let key = (
        task.request.database_id,
        task.request.tenant_id,
        "empty_col".to_string(),
    );
    core.doc_configs
        .insert(key, CollectionConfig::new("empty_col"));

    let check = RlsWriteCheck::NoPolicyApplies;
    let ret = ret_cols(&["id"]);
    let resp = core.execute_columnar_update(
        &task,
        ColumnarDml {
            collection: "empty_col",
            filter_bytes: &[],
            system_from: None,
            rls_write_check: &check,
            returning: Some(&ret),
            rls_filters: &[],
        },
        &[],
        MovedRowSurrogates::Bound(&[]),
        None,
    );
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    let rows: RowsPayload = zerompk::from_msgpack(resp.payload.as_bytes()).expect("rows");
    assert_eq!(rows.columns, vec!["id"]);
    assert!(rows.rows.is_empty());
}

fn query_count_and_sum(core: &mut CoreLoop, task: &ExecutionTask) -> (i64, Option<i64>) {
    use crate::data::executor::handlers::aggregate::exec::AggregateExecInputs;
    use crate::data::executor::response_codec::{RowContext, decode_row_payload_value};
    use nodedb_physical::physical_plan::AggregateSpec;

    let aggs = vec![
        AggregateSpec {
            function: "count".to_string(),
            alias: "cnt".to_string(),
            user_alias: Some("cnt".to_string()),
            field: "*".to_string(),
            expr: None,
            param: None,
        },
        AggregateSpec {
            function: "sum".to_string(),
            alias: "total".to_string(),
            user_alias: Some("total".to_string()),
            field: "v".to_string(),
            expr: None,
            param: None,
        },
    ];
    let resp = core.execute_aggregate(AggregateExecInputs {
        task,
        tid: task.request.tenant_id.as_u64(),
        collection: COLLECTION,
        input: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        group_by: &[],
        aggregates: &aggs,
        filters: &[],
        rls_filters: &[],
        having: &[],
        limit: usize::MAX,
        sub_group_by: &[],
        sub_aggregates: &[],
        grouping_sets: &[],
        sort_keys: &[],
    });
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    let decoded =
        decode_row_payload_value(resp.payload.as_bytes(), RowContext::Flat).expect("decode");
    let Value::Array(rows) = decoded else {
        panic!("expected array payload, got {decoded:?}");
    };
    let Value::Object(map) = &rows[0] else {
        panic!("expected row object, got {:?}", rows[0]);
    };
    let cnt = match map.get("cnt") {
        Some(Value::Integer(n)) => *n,
        other => panic!("unexpected cnt: {other:?}"),
    };
    let total = match map.get("total") {
        Some(Value::Integer(n)) => Some(*n),
        Some(Value::Null) => None,
        other => panic!("unexpected total: {other:?}"),
    };
    (cnt, total)
}

#[test]
fn update_and_delete_invalidate_aggregate_cache() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let task = make_default_task();
    seed(&mut core, &task, &[(1, 10), (2, 20), (3, 30)]);

    assert_eq!(query_count_and_sum(&mut core, &task), (3, Some(60)));
    assert_eq!(core.aggregate_cache.len(), 1);

    let check = RlsWriteCheck::NoPolicyApplies;
    let updates = vec![(
        "v".to_string(),
        UpdateValue::Literal(nodedb_types::value_to_msgpack(&Value::Integer(100)).expect("v")),
    )];

    // Unmatched filter (affected == 0) keeps cached result intact.
    let miss_filter = eq_filter("id", Value::Integer(999));
    let miss_upd = core.execute_columnar_update(
        &task,
        ColumnarDml {
            collection: COLLECTION,
            filter_bytes: &miss_filter,
            system_from: None,
            rls_write_check: &check,
            returning: None,
            rls_filters: &[],
        },
        &updates,
        MovedRowSurrogates::Bound(&[]),
        None,
    );
    assert_eq!(miss_upd.status, Status::Ok, "{:?}", miss_upd.error_code);
    assert_eq!(core.aggregate_cache.len(), 1);

    let hit_filter = eq_filter("id", Value::Integer(1));
    let hit_upd = core.execute_columnar_update(
        &task,
        ColumnarDml {
            collection: COLLECTION,
            filter_bytes: &hit_filter,
            system_from: None,
            rls_write_check: &check,
            returning: None,
            rls_filters: &[],
        },
        &updates,
        MovedRowSurrogates::Bound(&[]),
        None,
    );
    assert_eq!(hit_upd.status, Status::Ok, "{:?}", hit_upd.error_code);
    assert!(core.aggregate_cache.is_empty());
    assert_eq!(query_count_and_sum(&mut core, &task), (3, Some(150)));
    assert_eq!(core.aggregate_cache.len(), 1);

    let del_filter = eq_filter("id", Value::Integer(2));
    let hit_del = core.execute_columnar_delete(
        &task,
        ColumnarDml {
            collection: COLLECTION,
            filter_bytes: &del_filter,
            system_from: None,
            rls_write_check: &check,
            returning: None,
            rls_filters: &[],
        },
        None,
        None,
    );
    assert_eq!(hit_del.status, Status::Ok, "{:?}", hit_del.error_code);
    assert!(core.aggregate_cache.is_empty());
    assert_eq!(query_count_and_sum(&mut core, &task), (2, Some(130)));
}
