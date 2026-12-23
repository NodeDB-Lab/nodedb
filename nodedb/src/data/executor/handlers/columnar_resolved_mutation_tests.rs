use super::*;
use crate::data::executor::handlers::columnar_mutation::ColumnarDml;
use crate::data::executor::task::ExecutionTask;
use crate::types::{DatabaseId, TenantId, VShardId};
use nodedb_types::RlsWriteCheck;
use std::sync::Arc;

struct CoreHarness {
    core: CoreLoop,
    _req_tx: nodedb_bridge::buffer::Producer<crate::bridge::dispatch::BridgeRequest>,
    _resp_rx: nodedb_bridge::buffer::Consumer<crate::bridge::dispatch::BridgeResponse>,
    _dir: tempfile::TempDir,
}

fn make_core() -> CoreHarness {
    use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
    use nodedb_bridge::buffer::RingBuffer;

    let dir = tempfile::tempdir().expect("tempdir");
    let (req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
    let (resp_tx, resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
    let core = CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            req_rx,
            resp_tx,
            dir.path(),
            Arc::new(nodedb_types::OrdinalClock::new()),
            crate::data::executor::core_loop::test_governor(),
        ),
    )
    .expect("open core");
    CoreHarness {
        core,
        _req_tx: req_tx,
        _resp_rx: resp_rx,
        _dir: dir,
    }
}

const TID: u64 = 1;
const COLLECTION: &str = "resolved_m";

fn task_for(_core: &CoreHarness) -> ExecutionTask {
    CoreLoop::replay_task(
        TenantId::new(TID),
        DatabaseId::DEFAULT,
        VShardId::new(0),
        crate::bridge::envelope::PhysicalPlan::Columnar(
            nodedb_physical::physical_plan::ColumnarOp::Scan {
                collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
                projection: Vec::new(),
                limit: 0,
                filters: Vec::new(),
                rls_filters: Vec::new(),
                sort_keys: Vec::new(),
                system_time: nodedb_types::temporal::SystemTimeScope::Current,
                valid_at_ms: None,
                prefilter: None,
                computed_columns: Vec::new(),
            },
        ),
        None,
    )
}

fn row(id: i64, v: i64) -> Value {
    Value::Object(std::collections::HashMap::from([
        ("id".to_string(), Value::Integer(id)),
        ("v".to_string(), Value::Integer(v)),
    ]))
}

fn insert_rows(core: &mut CoreLoop, task: &ExecutionTask, rows: Vec<Value>) {
    let payload =
        nodedb_types::value_to_msgpack(&Value::Array(rows)).expect("encode insert payload");
    let resp = core.execute_columnar_insert(
        task,
        crate::data::executor::handlers::columnar_write::ColumnarInsertParams {
            collection: COLLECTION,
            payload: &payload,
            format: "msgpack",
            intent: nodedb_physical::physical_plan::ColumnarInsertIntent::Insert,
            on_conflict_updates: &[],
            surrogates: &[],
            schema_bytes: &[],
            provenance: None,
            system_from: None,
            restored_versions: &[],
            rls_write_check: &RlsWriteCheck::already_decided_elsewhere(),
            returning: None,
            rls_filters: &[],
            spatial_undo: None,
        },
    );
    assert_eq!(
        resp.status,
        crate::bridge::envelope::Status::Ok,
        "seed insert failed: {:?}",
        resp.error_code
    );
}

fn scan_ids(core: &mut CoreLoop) -> Vec<(i64, i64)> {
    let key = (
        DatabaseId::DEFAULT,
        TenantId::new(TID),
        COLLECTION.to_string(),
    );
    let engine = core
        .columnar_engines
        .get(&key)
        .expect("columnar engine present");
    let schema = engine.schema();
    let id_idx = schema
        .columns
        .iter()
        .position(|c| c.name == "id")
        .expect("id column");
    let v_idx = schema
        .columns
        .iter()
        .position(|c| c.name == "v")
        .expect("v column");
    engine
        .scan_memtable_rows()
        .map(|r| {
            let r = r.expect("read");
            let id = match &r[id_idx] {
                Value::Integer(n) => *n,
                other => panic!("expected integer id, got {other:?}"),
            };
            let v = match &r[v_idx] {
                Value::Integer(n) => *n,
                other => panic!("expected integer v, got {other:?}"),
            };
            (id, v)
        })
        .collect()
}

/// Build a schema-ordered post-image row `(id, v)` for a resolved-update
/// test. Column order is inferred from `HashMap` iteration when the
/// engine's schema is created from the first inserted row (see
/// `scan_ids`'s doc comment), so it cannot be assumed positionally —
/// this always looks it up.
fn resolved_row(core: &CoreLoop, id_v: i64, v_v: i64) -> Vec<Value> {
    let key = (
        DatabaseId::DEFAULT,
        TenantId::new(TID),
        COLLECTION.to_string(),
    );
    let schema = core
        .columnar_engines
        .get(&key)
        .expect("columnar engine present")
        .schema();
    let id_idx = schema
        .columns
        .iter()
        .position(|c| c.name == "id")
        .expect("id column");
    let v_idx = schema
        .columns
        .iter()
        .position(|c| c.name == "v")
        .expect("v column");
    let mut out = vec![Value::Null; schema.columns.len()];
    out[id_idx] = Value::Integer(id_v);
    out[v_idx] = Value::Integer(v_v);
    out
}

#[test]
fn resolved_update_applies_exactly_the_shipped_post_images() {
    let mut h = make_core();
    let task = task_for(&h);
    insert_rows(&mut h.core, &task, vec![row(1, 10), row(2, 20), row(3, 30)]);

    let rows = vec![
        (Value::Integer(1), resolved_row(&h.core, 1, 999)),
        (Value::Integer(3), resolved_row(&h.core, 3, 888)),
    ];
    let resp = h.core.execute_columnar_resolved_update(
        &task,
        ColumnarResolvedUpdate {
            collection: COLLECTION,
            rows: &rows,
            moved: MovedRowSurrogates::Bound(&[]),
            system_from: None,
            rls_write_check: &RlsWriteCheck::decided_earlier_in_request(),
            returning: None,
            rls_filters: &[],
        },
        None,
    );
    assert_eq!(resp.status, crate::bridge::envelope::Status::Ok);

    let mut ids = scan_ids(&mut h.core);
    ids.sort();
    assert_eq!(ids, vec![(1, 999), (2, 20), (3, 888)]);
}

#[test]
fn resolved_delete_removes_exactly_the_shipped_pks() {
    let mut h = make_core();
    let task = task_for(&h);
    insert_rows(&mut h.core, &task, vec![row(1, 10), row(2, 20), row(3, 30)]);

    let pks = vec![Value::Integer(2)];
    let resp = h.core.execute_columnar_resolved_delete(
        &task,
        ColumnarResolvedDelete {
            collection: COLLECTION,
            pks: &pks,
            system_from: None,
            returning: None,
            rls_filters: &[],
        },
        None,
    );
    assert_eq!(resp.status, crate::bridge::envelope::Status::Ok);

    let mut ids = scan_ids(&mut h.core);
    ids.sort();
    assert_eq!(ids, vec![(1, 10), (3, 30)]);
}

#[test]
fn missing_shipped_pk_retries_and_mutates_nothing() {
    let mut h = make_core();
    let task = task_for(&h);
    insert_rows(&mut h.core, &task, vec![row(1, 10), row(2, 20)]);

    // PK 99 does not exist: the whole statement must be refused, and the
    // valid row (PK 1) must NOT be updated either.
    let rows = vec![
        (Value::Integer(1), resolved_row(&h.core, 1, 999)),
        (Value::Integer(99), resolved_row(&h.core, 99, 1)),
    ];
    let resp = h.core.execute_columnar_resolved_update(
        &task,
        ColumnarResolvedUpdate {
            collection: COLLECTION,
            rows: &rows,
            moved: MovedRowSurrogates::Bound(&[]),
            system_from: None,
            rls_write_check: &RlsWriteCheck::decided_earlier_in_request(),
            returning: None,
            rls_filters: &[],
        },
        None,
    );
    assert_eq!(
        resp.error_code.as_deref(),
        Some(&ErrorCode::OllpRetryRequired),
        "missing shipped PK must yield OllpRetryRequired"
    );

    let mut ids = scan_ids(&mut h.core);
    ids.sort();
    assert_eq!(
        ids,
        vec![(1, 10), (2, 20)],
        "collection must be unchanged after a drift-check refusal"
    );
}

#[test]
fn missing_shipped_pk_on_delete_retries_and_mutates_nothing() {
    let mut h = make_core();
    let task = task_for(&h);
    insert_rows(&mut h.core, &task, vec![row(1, 10), row(2, 20)]);

    let pks = vec![Value::Integer(1), Value::Integer(99)];
    let resp = h.core.execute_columnar_resolved_delete(
        &task,
        ColumnarResolvedDelete {
            collection: COLLECTION,
            pks: &pks,
            system_from: None,
            returning: None,
            rls_filters: &[],
        },
        None,
    );
    assert_eq!(
        resp.error_code.as_deref(),
        Some(&ErrorCode::OllpRetryRequired)
    );

    let mut ids = scan_ids(&mut h.core);
    ids.sort();
    assert_eq!(ids, vec![(1, 10), (2, 20)]);
}

#[test]
fn resolved_update_still_consults_the_write_gate() {
    let mut h = make_core();
    let task = task_for(&h);
    insert_rows(&mut h.core, &task, vec![row(1, 10)]);

    let owner_policy = {
        let filter = crate::bridge::scan_filter::ScanFilter {
            field: "v".to_string(),
            op: nodedb_query::scan_filter::FilterOp::Eq,
            value: Value::Integer(1),
            clauses: Vec::new(),
            expr: None,
        };
        zerompk::to_msgpack_vec(&vec![filter]).expect("encode policy filter")
    };

    let rows = vec![(Value::Integer(1), resolved_row(&h.core, 1, 999))];
    let resp = h.core.execute_columnar_resolved_update(
        &task,
        ColumnarResolvedUpdate {
            collection: COLLECTION,
            rows: &rows,
            moved: MovedRowSurrogates::Bound(&[]),
            system_from: None,
            rls_write_check: &RlsWriteCheck::Predicate(owner_policy),
            returning: None,
            rls_filters: &[],
        },
        None,
    );
    assert_eq!(
        resp.status,
        crate::bridge::envelope::Status::Error,
        "a post-image that violates the shipped predicate must be rejected, \
         proving the gate is consulted rather than bypassed"
    );

    let mut ids = scan_ids(&mut h.core);
    ids.sort();
    assert_eq!(
        ids,
        vec![(1, 10)],
        "rejected update must not mutate the row"
    );
}

/// Seed rows into a collection whose `v` column is declared `SMALLINT`.
fn insert_smallint_rows(core: &mut CoreLoop, task: &ExecutionTask, rows: Vec<Value>) {
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("v", ColumnType::Int64).with_declared_width("SMALLINT"),
    ])
    .expect("valid schema");
    let schema_bytes = zerompk::to_msgpack_vec(&schema).expect("encode schema");
    let payload =
        nodedb_types::value_to_msgpack(&Value::Array(rows)).expect("encode insert payload");
    let resp = core.execute_columnar_insert(
        task,
        crate::data::executor::handlers::columnar_write::ColumnarInsertParams {
            collection: COLLECTION,
            payload: &payload,
            format: "msgpack",
            intent: nodedb_physical::physical_plan::ColumnarInsertIntent::Insert,
            on_conflict_updates: &[],
            surrogates: &[],
            schema_bytes: &schema_bytes,
            provenance: None,
            system_from: None,
            restored_versions: &[],
            rls_write_check: &RlsWriteCheck::already_decided_elsewhere(),
            returning: None,
            rls_filters: &[],
            spatial_undo: None,
        },
    );
    assert_eq!(
        resp.status,
        crate::bridge::envelope::Status::Ok,
        "seed insert failed: {:?}",
        resp.error_code
    );
}

fn is_out_of_range(resp: &crate::bridge::envelope::Response) -> bool {
    matches!(
        resp.error_code.as_deref(),
        Some(ErrorCode::NumericValueOutOfRange { .. })
    )
}

/// A SMALLINT column refuses a value past its width on INSERT.
#[test]
fn declared_smallint_refuses_an_insert_past_its_width() {
    let mut h = make_core();
    let task = task_for(&h);
    insert_smallint_rows(&mut h.core, &task, vec![row(1, 1)]);

    let payload =
        nodedb_types::value_to_msgpack(&Value::Array(vec![row(2, 40000)])).expect("encode");
    let resp = h.core.execute_columnar_insert(
        &task,
        crate::data::executor::handlers::columnar_write::ColumnarInsertParams {
            collection: COLLECTION,
            payload: &payload,
            format: "msgpack",
            intent: nodedb_physical::physical_plan::ColumnarInsertIntent::Insert,
            on_conflict_updates: &[],
            surrogates: &[],
            schema_bytes: &[],
            provenance: None,
            system_from: None,
            restored_versions: &[],
            rls_write_check: &RlsWriteCheck::already_decided_elsewhere(),
            returning: None,
            rls_filters: &[],
            spatial_undo: None,
        },
    );
    assert!(is_out_of_range(&resp), "{:?}", resp.error_code);
    assert_eq!(scan_ids(&mut h.core), vec![(1, 1)]);
}

/// A computed post-image past the declared width, here `v + 39999` over a
/// stored `1`, refuses the whole resolved update and changes no row.
#[test]
fn resolved_update_past_a_declared_width_changes_nothing() {
    let mut h = make_core();
    let task = task_for(&h);
    insert_smallint_rows(&mut h.core, &task, vec![row(1, 1), row(2, 2)]);

    let rows = vec![
        (Value::Integer(1), resolved_row(&h.core, 1, 40000)),
        (Value::Integer(2), resolved_row(&h.core, 2, 3)),
    ];
    let resp = h.core.execute_columnar_resolved_update(
        &task,
        ColumnarResolvedUpdate {
            collection: COLLECTION,
            rows: &rows,
            moved: MovedRowSurrogates::Bound(&[]),
            system_from: None,
            rls_write_check: &RlsWriteCheck::decided_earlier_in_request(),
            returning: None,
            rls_filters: &[],
        },
        None,
    );
    assert!(is_out_of_range(&resp), "{:?}", resp.error_code);

    let mut ids = scan_ids(&mut h.core);
    ids.sort();
    assert_eq!(ids, vec![(1, 1), (2, 2)]);
}

/// A predicate update whose post-image is past the declared width is
/// refused before the first row changes.
#[test]
fn predicate_update_past_a_declared_width_changes_nothing() {
    let mut h = make_core();
    let task = task_for(&h);
    insert_smallint_rows(&mut h.core, &task, vec![row(1, 1), row(2, 2)]);

    let updates = vec![(
        "v".to_string(),
        nodedb_physical::physical_plan::UpdateValue::Literal(
            nodedb_types::value_to_msgpack(&Value::Integer(40000)).expect("encode"),
        ),
    )];
    let resp = h.core.execute_columnar_update(
        &task,
        ColumnarDml {
            collection: COLLECTION,
            filter_bytes: &[],
            system_from: None,
            rls_write_check: &RlsWriteCheck::decided_earlier_in_request(),
            returning: None,
            rls_filters: &[],
        },
        &updates,
        MovedRowSurrogates::Bound(&[]),
        None,
    );
    assert!(is_out_of_range(&resp), "{:?}", resp.error_code);

    let mut ids = scan_ids(&mut h.core);
    ids.sort();
    assert_eq!(ids, vec![(1, 1), (2, 2)]);
}

#[test]
fn resolved_update_and_delete_returning_emit_post_and_pre_images() {
    use crate::data::executor::response_codec::RowsPayload;
    use nodedb_physical::physical_plan::{ReturningColumns, ReturningSpec};

    let mut h = make_core();
    let task = task_for(&h);
    insert_rows(&mut h.core, &task, vec![row(1, 10), row(2, 20)]);

    let spec = ReturningSpec {
        columns: ReturningColumns::Star,
        precommit: None,
    };
    let rows = vec![(Value::Integer(1), resolved_row(&h.core, 1, 777))];
    let upd = h.core.execute_columnar_resolved_update(
        &task,
        ColumnarResolvedUpdate {
            collection: COLLECTION,
            rows: &rows,
            moved: MovedRowSurrogates::Bound(&[]),
            system_from: None,
            rls_write_check: &RlsWriteCheck::decided_earlier_in_request(),
            returning: Some(&spec),
            rls_filters: &[],
        },
        None,
    );
    assert_eq!(upd.status, crate::bridge::envelope::Status::Ok);
    let upd_payload: RowsPayload = zerompk::from_msgpack(upd.payload.as_bytes()).expect("rows");
    assert_eq!(upd_payload.rows.len(), 1);
    assert_eq!(upd_payload.rows[0][0].0, Value::Integer(1));
    assert_eq!(upd_payload.rows[0][1].0, Value::Integer(777));

    let del = h.core.execute_columnar_resolved_delete(
        &task,
        ColumnarResolvedDelete {
            collection: COLLECTION,
            pks: &[Value::Integer(2)],
            system_from: None,
            returning: Some(&spec),
            rls_filters: &[],
        },
        None,
    );
    assert_eq!(del.status, crate::bridge::envelope::Status::Ok);
    let del_payload: RowsPayload = zerompk::from_msgpack(del.payload.as_bytes()).expect("rows");
    assert_eq!(del_payload.rows.len(), 1);
    assert_eq!(del_payload.rows[0][0].0, Value::Integer(2));
    assert_eq!(del_payload.rows[0][1].0, Value::Integer(20));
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
        tid: TID,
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
    assert_eq!(resp.status, crate::bridge::envelope::Status::Ok);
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
fn resolved_update_and_delete_invalidate_aggregate_cache() {
    let mut h = make_core();
    let task = task_for(&h);
    insert_rows(&mut h.core, &task, vec![row(1, 10), row(2, 20), row(3, 30)]);

    assert_eq!(query_count_and_sum(&mut h.core, &task), (3, Some(60)));
    assert_eq!(h.core.aggregate_cache.len(), 1);

    // No-op resolved write (affected == 0) must keep existing cache entry intact.
    let noop_upd = h.core.execute_columnar_resolved_update(
        &task,
        ColumnarResolvedUpdate {
            collection: COLLECTION,
            rows: &[],
            moved: MovedRowSurrogates::Bound(&[]),
            system_from: None,
            rls_write_check: &RlsWriteCheck::decided_earlier_in_request(),
            returning: None,
            rls_filters: &[],
        },
        None,
    );
    assert_eq!(noop_upd.status, crate::bridge::envelope::Status::Ok);
    assert_eq!(h.core.aggregate_cache.len(), 1);

    // Unrelated collection entry must remain cached after mutating `COLLECTION`.
    let unrelated_key = (
        DatabaseId::DEFAULT,
        TenantId::new(TID),
        "other_col\0entry".to_string(),
    );
    h.core.aggregate_cache.insert(
        unrelated_key.clone(),
        crate::data::executor::handlers::aggregate::AggregateCacheEntry {
            kv_epoch: 0,
            payload: Vec::new(),
        },
    );

    let rows = vec![(Value::Integer(1), resolved_row(&h.core, 1, 100))];
    let upd = h.core.execute_columnar_resolved_update(
        &task,
        ColumnarResolvedUpdate {
            collection: COLLECTION,
            rows: &rows,
            moved: MovedRowSurrogates::Bound(&[]),
            system_from: None,
            rls_write_check: &RlsWriteCheck::decided_earlier_in_request(),
            returning: None,
            rls_filters: &[],
        },
        None,
    );
    assert_eq!(upd.status, crate::bridge::envelope::Status::Ok);
    assert_eq!(h.core.aggregate_cache.len(), 1);
    assert!(h.core.aggregate_cache.contains_key(&unrelated_key));
    assert_eq!(query_count_and_sum(&mut h.core, &task), (3, Some(150)));
    assert_eq!(h.core.aggregate_cache.len(), 2);

    let del = h.core.execute_columnar_resolved_delete(
        &task,
        ColumnarResolvedDelete {
            collection: COLLECTION,
            pks: &[Value::Integer(2)],
            system_from: None,
            returning: None,
            rls_filters: &[],
        },
        None,
    );
    assert_eq!(del.status, crate::bridge::envelope::Status::Ok);
    assert_eq!(h.core.aggregate_cache.len(), 1);
    assert!(h.core.aggregate_cache.contains_key(&unrelated_key));
    assert_eq!(query_count_and_sum(&mut h.core, &task), (2, Some(130)));
}

fn eq_filter(field: &str, v: i64) -> crate::bridge::scan_filter::ScanFilter {
    crate::bridge::scan_filter::ScanFilter {
        field: field.to_string(),
        op: nodedb_query::scan_filter::FilterOp::Eq,
        value: Value::Integer(v),
        clauses: Vec::new(),
        expr: None,
    }
}

fn collection_schema(core: &CoreLoop) -> nodedb_types::columnar::ColumnarSchema {
    let key = (
        DatabaseId::DEFAULT,
        TenantId::new(TID),
        COLLECTION.to_string(),
    );
    core.columnar_engines
        .get(&key)
        .expect("columnar engine present")
        .schema()
        .clone()
}

fn concurrent_non_pk_update(core: &mut CoreLoop, task: &ExecutionTask, id: i64, new_v: i64) {
    let filter_bytes = zerompk::to_msgpack_vec(&vec![eq_filter("id", id)]).expect("filter");
    let updates = vec![(
        "v".to_string(),
        nodedb_physical::physical_plan::UpdateValue::Literal(
            nodedb_types::value_to_msgpack(&Value::Integer(new_v)).expect("encode lit"),
        ),
    )];
    let resp = core.execute_columnar_update(
        task,
        ColumnarDml {
            collection: COLLECTION,
            filter_bytes: &filter_bytes,
            system_from: None,
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: &[],
        },
        &updates,
        MovedRowSurrogates::Bound(&[]),
        None,
    );
    assert_eq!(resp.status, crate::bridge::envelope::Status::Ok);
}

#[test]
fn concurrent_non_pk_update_triggers_ollp_retry_for_resolved_update() {
    use crate::data::executor::handlers::columnar_resolve::ResolveVersionedUpdateParams;

    let mut h = make_core();
    let task = task_for(&h);
    insert_rows(&mut h.core, &task, vec![row(1, 10), row(2, 20)]);
    let schema = collection_schema(&h.core);

    let filter = [eq_filter("v", 10)];
    let updates = vec![(
        "v".to_string(),
        nodedb_physical::physical_plan::UpdateValue::Literal(
            nodedb_types::value_to_msgpack(&Value::Integer(999)).expect("encode lit"),
        ),
    )];
    let (resolved, versions) = h
        .core
        .resolve_columnar_update_rows_with_versions(ResolveVersionedUpdateParams {
            database_id: DatabaseId::DEFAULT,
            tid: TID,
            collection: COLLECTION,
            schema: &schema,
            filter_predicates: &filter,
            updates: &updates,
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
        })
        .expect("resolve update");
    assert_eq!(resolved.len(), 1);
    assert_eq!(versions.len(), 1);

    concurrent_non_pk_update(&mut h.core, &task, 1, 200);

    let resp = h.core.execute_columnar_resolved_update_checked(
        &task,
        CheckedColumnarResolvedUpdate {
            collection: COLLECTION,
            rows: &resolved,
            new_surrogates: &[],
            expected_versions: &versions,
            system_from: None,
            rls_write_check: &RlsWriteCheck::decided_earlier_in_request(),
            returning: None,
            rls_filters: &[],
        },
    );
    assert_eq!(
        resp.error_code.as_deref(),
        Some(&ErrorCode::OllpRetryRequired)
    );
    let mut ids = scan_ids(&mut h.core);
    ids.sort();
    assert_eq!(ids, vec![(1, 200), (2, 20)]);
}

#[test]
fn concurrent_aba_non_pk_update_triggers_ollp_retry() {
    use crate::data::executor::handlers::columnar_resolve::ResolveVersionedUpdateParams;

    let mut h = make_core();
    let task = task_for(&h);
    insert_rows(&mut h.core, &task, vec![row(1, 10)]);
    let schema = collection_schema(&h.core);

    let filter = [eq_filter("v", 10)];
    let updates = vec![(
        "v".to_string(),
        nodedb_physical::physical_plan::UpdateValue::Literal(
            nodedb_types::value_to_msgpack(&Value::Integer(999)).expect("encode lit"),
        ),
    )];
    let (resolved, versions) = h
        .core
        .resolve_columnar_update_rows_with_versions(ResolveVersionedUpdateParams {
            database_id: DatabaseId::DEFAULT,
            tid: TID,
            collection: COLLECTION,
            schema: &schema,
            filter_predicates: &filter,
            updates: &updates,
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
        })
        .expect("resolve update");

    concurrent_non_pk_update(&mut h.core, &task, 1, 20);
    concurrent_non_pk_update(&mut h.core, &task, 1, 10);

    let resp = h.core.execute_columnar_resolved_update_checked(
        &task,
        CheckedColumnarResolvedUpdate {
            collection: COLLECTION,
            rows: &resolved,
            new_surrogates: &[],
            expected_versions: &versions,
            system_from: None,
            rls_write_check: &RlsWriteCheck::decided_earlier_in_request(),
            returning: None,
            rls_filters: &[],
        },
    );
    assert_eq!(
        resp.error_code.as_deref(),
        Some(&ErrorCode::OllpRetryRequired)
    );
    assert_eq!(scan_ids(&mut h.core), vec![(1, 10)]);
}

#[test]
fn concurrent_non_pk_update_triggers_ollp_retry_for_resolved_delete() {
    use crate::data::executor::handlers::columnar_resolve::ResolveVersionedDeleteParams;

    let mut h = make_core();
    let task = task_for(&h);
    insert_rows(&mut h.core, &task, vec![row(1, 10), row(2, 20)]);
    let schema = collection_schema(&h.core);

    let filter = [eq_filter("id", 1)];
    let (pks, versions) = h
        .core
        .resolve_columnar_delete_rows_with_versions(ResolveVersionedDeleteParams {
            database_id: DatabaseId::DEFAULT,
            tid: TID,
            collection: COLLECTION,
            schema: &schema,
            filter_predicates: &filter,
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
        })
        .expect("resolve delete");
    assert_eq!(pks.len(), 1);

    concurrent_non_pk_update(&mut h.core, &task, 1, 555);

    let resp = h.core.execute_columnar_resolved_delete_checked(
        &task,
        CheckedColumnarResolvedDelete {
            collection: COLLECTION,
            pks: &pks,
            expected_versions: &versions,
            system_from: None,
            returning: None,
            rls_filters: &[],
        },
    );
    assert_eq!(
        resp.error_code.as_deref(),
        Some(&ErrorCode::OllpRetryRequired)
    );
    let mut ids = scan_ids(&mut h.core);
    ids.sort();
    assert_eq!(ids, vec![(1, 555), (2, 20)]);
}

#[test]
fn checked_resolved_update_and_delete_apply_when_versions_match() {
    use crate::data::executor::handlers::columnar_resolve::{
        ResolveVersionedDeleteParams, ResolveVersionedUpdateParams,
    };

    let mut h = make_core();
    let task = task_for(&h);
    insert_rows(&mut h.core, &task, vec![row(1, 10), row(2, 20)]);
    let schema = collection_schema(&h.core);

    let upd_filter = [eq_filter("id", 1)];
    let updates = vec![(
        "v".to_string(),
        nodedb_physical::physical_plan::UpdateValue::Literal(
            nodedb_types::value_to_msgpack(&Value::Integer(111)).expect("encode lit"),
        ),
    )];
    let (resolved, upd_versions) = h
        .core
        .resolve_columnar_update_rows_with_versions(ResolveVersionedUpdateParams {
            database_id: DatabaseId::DEFAULT,
            tid: TID,
            collection: COLLECTION,
            schema: &schema,
            filter_predicates: &upd_filter,
            updates: &updates,
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
        })
        .expect("resolve update");
    let upd_resp = h.core.execute_columnar_resolved_update_checked(
        &task,
        CheckedColumnarResolvedUpdate {
            collection: COLLECTION,
            rows: &resolved,
            new_surrogates: &[],
            expected_versions: &upd_versions,
            system_from: None,
            rls_write_check: &RlsWriteCheck::decided_earlier_in_request(),
            returning: None,
            rls_filters: &[],
        },
    );
    assert_eq!(upd_resp.status, crate::bridge::envelope::Status::Ok);

    let del_filter = [eq_filter("id", 2)];
    let (pks, del_versions) = h
        .core
        .resolve_columnar_delete_rows_with_versions(ResolveVersionedDeleteParams {
            database_id: DatabaseId::DEFAULT,
            tid: TID,
            collection: COLLECTION,
            schema: &schema,
            filter_predicates: &del_filter,
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
        })
        .expect("resolve delete");
    let del_resp = h.core.execute_columnar_resolved_delete_checked(
        &task,
        CheckedColumnarResolvedDelete {
            collection: COLLECTION,
            pks: &pks,
            expected_versions: &del_versions,
            system_from: None,
            returning: None,
            rls_filters: &[],
        },
    );
    assert_eq!(del_resp.status, crate::bridge::envelope::Status::Ok);
    assert_eq!(scan_ids(&mut h.core), vec![(1, 111)]);
}
