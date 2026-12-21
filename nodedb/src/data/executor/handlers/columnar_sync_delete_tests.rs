use std::collections::HashMap;

use nodedb_physical::physical_plan::ColumnarInsertIntent;
use nodedb_types::RlsWriteCheck;
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
use nodedb_types::sync::wire::{SyncAckResult, SyncOutcome};

use super::*;
use crate::bridge::envelope::ErrorCode;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::columnar_mutation::ColumnarDml;
use crate::data::executor::handlers::columnar_write::ColumnarInsertParams;

const SINGLE: &str = "single_pk";
const COMPOSITE: &str = "composite_pk";

fn prov(epoch: u64, seq: u64) -> SyncProvenance {
    SyncProvenance {
        producer_id: 21,
        epoch,
        stream_id: 9,
        seq,
    }
}

fn single_schema() -> Vec<u8> {
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("v", ColumnType::Int64),
    ])
    .expect("schema");
    zerompk::to_msgpack_vec(&schema).expect("encode schema")
}

fn composite_schema() -> Vec<u8> {
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("region", ColumnType::String).with_primary_key(),
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("v", ColumnType::Int64),
    ])
    .expect("schema");
    zerompk::to_msgpack_vec(&schema).expect("encode schema")
}

fn single_row(id: i64) -> Value {
    Value::Object(HashMap::from([
        ("id".to_string(), Value::Integer(id)),
        ("v".to_string(), Value::Integer(id * 10)),
    ]))
}

fn composite_row(region: &str, id: i64) -> Value {
    Value::Object(HashMap::from([
        ("region".to_string(), Value::String(region.into())),
        ("id".to_string(), Value::Integer(id)),
        ("v".to_string(), Value::Integer(id * 10)),
    ]))
}

fn composite_key(region: &str, id: i64) -> Value {
    Value::Array(vec![Value::String(region.into()), Value::Integer(id)])
}

fn seed(core: &mut CoreLoop, collection: &str, schema: &[u8], rows: Vec<Value>) {
    let task = make_default_task();
    let payload = nodedb_types::value_to_msgpack(&Value::Array(rows)).expect("encode rows");
    let response = core.execute_columnar_insert(
        &task,
        ColumnarInsertParams {
            collection,
            payload: &payload,
            format: "msgpack",
            intent: ColumnarInsertIntent::Insert,
            on_conflict_updates: &[],
            surrogates: &[],
            schema_bytes: schema,
            provenance: None,
            system_from: None,
            restored_versions: &[],
            rls_write_check: &RlsWriteCheck::already_decided_elsewhere(),
            returning: None,
            rls_filters: &[],
            spatial_undo: None,
        },
    );
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
}

fn live_rows(core: &CoreLoop, collection: &str) -> usize {
    let task = make_default_task();
    let key = (
        task.request.database_id,
        task.request.tenant_id,
        collection.to_string(),
    );
    core.columnar_engines
        .get(&key)
        .map_or(0, |engine| engine.live_row_count())
}

fn sync_delete_with_check(
    core: &mut CoreLoop,
    collection: &str,
    pks: &[Value],
    p: &SyncProvenance,
    rls_write_check: RlsWriteCheck,
) -> Response {
    let mut task = make_default_task();
    task.request.plan = crate::bridge::envelope::PhysicalPlan::Columnar(
        nodedb_physical::physical_plan::ColumnarOp::ResolvedDelete {
            collection: nodedb_types::QualifiedCollection::new(
                task.request.database_id,
                collection,
            ),
            pks: pks.to_vec(),
            expected_versions: Vec::new(),
            system_from: None,
            rls_write_check,
            provenance: Some(p.clone()),
            returning: None,
            rls_filters: Vec::new(),
        },
    );
    core.execute_columnar_sync_delete(&task, collection, pks, None, p)
}

fn sync_delete(
    core: &mut CoreLoop,
    collection: &str,
    pks: &[Value],
    p: &SyncProvenance,
) -> Response {
    sync_delete_with_check(core, collection, pks, p, RlsWriteCheck::NoPolicyApplies)
}

fn sync_truncate(core: &mut CoreLoop, collection: &str, p: &SyncProvenance) -> Response {
    let task = make_default_task();
    core.execute_columnar_sync_truncate(&task, collection, TruncateHistory::of(false, None), p)
}

fn ack(response: &Response) -> SyncAckResult {
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    zerompk::from_msgpack(&response.payload).expect("typed ack")
}

#[test]
fn sync_delete_applies_once() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed(
        &mut core,
        SINGLE,
        &single_schema(),
        vec![single_row(1), single_row(2)],
    );

    let result = ack(&sync_delete(
        &mut core,
        SINGLE,
        &[Value::Integer(1)],
        &prov(1, 1),
    ));
    assert_eq!(result.outcome, SyncOutcome::Ack(AckStatus::Applied));
    assert_eq!(result.applied_seq, 1);
    assert_eq!(live_rows(&core, SINGLE), 1);
}

#[test]
fn duplicate_sync_delete_keeps_a_reinserted_row() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed(&mut core, SINGLE, &single_schema(), vec![single_row(1)]);
    ack(&sync_delete(
        &mut core,
        SINGLE,
        &[Value::Integer(1)],
        &prov(1, 1),
    ));
    assert_eq!(live_rows(&core, SINGLE), 0);

    seed(&mut core, SINGLE, &single_schema(), vec![single_row(1)]);
    let result = ack(&sync_delete(
        &mut core,
        SINGLE,
        &[Value::Integer(1)],
        &prov(1, 1),
    ));
    assert_eq!(result.outcome, SyncOutcome::Ack(AckStatus::Duplicate));
    assert_eq!(result.applied_seq, 1);
    assert_eq!(
        live_rows(&core, SINGLE),
        1,
        "a duplicate frame deletes nothing"
    );
}

#[test]
fn missing_key_is_skipped_and_the_frame_commits() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed(
        &mut core,
        SINGLE,
        &single_schema(),
        vec![single_row(1), single_row(2)],
    );

    let pks = [Value::Integer(99), Value::Integer(2)];
    let result = ack(&sync_delete(&mut core, SINGLE, &pks, &prov(1, 1)));
    assert_eq!(result.outcome, SyncOutcome::Ack(AckStatus::Applied));
    assert_eq!(result.applied_seq, 1);
    assert_eq!(live_rows(&core, SINGLE), 1);

    // A collection this core never wrote holds no row: the frame commits.
    let result = ack(&sync_delete(
        &mut core,
        "absent",
        &[Value::Integer(1)],
        &prov(1, 2),
    ));
    assert_eq!(result.outcome, SyncOutcome::Ack(AckStatus::Applied));
    assert_eq!(result.applied_seq, 2);
}

#[test]
fn empty_keys_frame_admits_and_commits_its_sequence() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed(&mut core, SINGLE, &single_schema(), vec![single_row(1)]);

    let result = ack(&sync_delete(&mut core, SINGLE, &[], &prov(1, 1)));
    assert_eq!(result.outcome, SyncOutcome::Ack(AckStatus::Applied));
    assert_eq!(result.applied_seq, 1);
    assert_eq!(live_rows(&core, SINGLE), 1);
}

#[test]
fn stale_epoch_sync_delete_is_fenced() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed(
        &mut core,
        SINGLE,
        &single_schema(),
        vec![single_row(1), single_row(2)],
    );
    ack(&sync_delete(
        &mut core,
        SINGLE,
        &[Value::Integer(1)],
        &prov(3, 1),
    ));

    let result = ack(&sync_delete(
        &mut core,
        SINGLE,
        &[Value::Integer(2)],
        &prov(2, 2),
    ));
    assert_eq!(result.outcome, SyncOutcome::Ack(AckStatus::Fenced));
    assert_eq!(
        live_rows(&core, SINGLE),
        1,
        "a fenced frame deletes nothing"
    );
}

#[test]
fn sequence_gap_holds_the_frame() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed(&mut core, SINGLE, &single_schema(), vec![single_row(1)]);

    let result = ack(&sync_delete(
        &mut core,
        SINGLE,
        &[Value::Integer(1)],
        &prov(1, 3),
    ));
    assert_eq!(
        result.outcome,
        SyncOutcome::Ack(AckStatus::Gap { expected: 1 })
    );
    assert_eq!(live_rows(&core, SINGLE), 1);
}

#[test]
fn sync_truncate_is_gated_like_a_delete() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed(
        &mut core,
        SINGLE,
        &single_schema(),
        vec![single_row(1), single_row(2)],
    );

    let result = ack(&sync_truncate(&mut core, SINGLE, &prov(2, 1)));
    assert_eq!(result.outcome, SyncOutcome::Ack(AckStatus::Applied));
    assert_eq!(result.applied_seq, 1);
    assert_eq!(live_rows(&core, SINGLE), 0);

    seed(&mut core, SINGLE, &single_schema(), vec![single_row(3)]);
    let result = ack(&sync_truncate(&mut core, SINGLE, &prov(2, 1)));
    assert_eq!(result.outcome, SyncOutcome::Ack(AckStatus::Duplicate));
    let result = ack(&sync_truncate(&mut core, SINGLE, &prov(1, 2)));
    assert_eq!(result.outcome, SyncOutcome::Ack(AckStatus::Fenced));
    assert_eq!(
        live_rows(&core, SINGLE),
        1,
        "no gated truncate removes a row"
    );

    // A truncate of a collection this core never wrote still commits.
    let result = ack(&sync_truncate(&mut core, "absent", &prov(2, 2)));
    assert_eq!(result.outcome, SyncOutcome::Ack(AckStatus::Applied));
    assert_eq!(result.applied_seq, 2);
}

#[test]
fn composite_key_sync_delete_removes_only_its_row() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed(
        &mut core,
        COMPOSITE,
        &composite_schema(),
        vec![composite_row("eu", 1), composite_row("us", 1)],
    );

    let result = ack(&sync_delete(
        &mut core,
        COMPOSITE,
        &[composite_key("eu", 1)],
        &prov(1, 1),
    ));
    assert_eq!(result.outcome, SyncOutcome::Ack(AckStatus::Applied));
    assert_eq!(live_rows(&core, COMPOSITE), 1);
}

#[test]
fn composite_key_of_the_wrong_shape_is_refused_and_consumes_its_sequence() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed(
        &mut core,
        COMPOSITE,
        &composite_schema(),
        vec![composite_row("eu", 1)],
    );

    let response = sync_delete(&mut core, COMPOSITE, &[Value::Integer(1)], &prov(1, 1));
    assert_eq!(response.status, Status::Error);
    assert!(
        matches!(
            response.error_code.as_deref(),
            Some(ErrorCode::SyncRejected { applied_seq: 1, .. })
        ),
        "{:?}",
        response.error_code
    );
    assert_eq!(live_rows(&core, COMPOSITE), 1);
}

#[test]
fn composite_key_sql_delete_removes_the_matching_row() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed(
        &mut core,
        COMPOSITE,
        &composite_schema(),
        vec![composite_row("eu", 1), composite_row("us", 1)],
    );

    let filter = |field: &str, value: Value| crate::bridge::scan_filter::ScanFilter {
        field: field.to_string(),
        op: nodedb_query::scan_filter::FilterOp::Eq,
        value,
        clauses: Vec::new(),
        expr: None,
    };
    let filters = vec![
        filter("region", Value::String("eu".into())),
        filter("id", Value::Integer(1)),
    ];
    let filter_bytes = zerompk::to_msgpack_vec(&filters).expect("encode filters");
    let task = make_default_task();
    let response = core.execute_columnar_delete(
        &task,
        ColumnarDml {
            collection: COMPOSITE,
            filter_bytes: &filter_bytes,
            system_from: None,
            rls_write_check: &RlsWriteCheck::already_decided_elsewhere(),
            returning: None,
            rls_filters: &[],
        },
        None,
        None,
    );
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    assert_eq!(live_rows(&core, COMPOSITE), 1);

    let response = core.execute_columnar_resolved_delete(
        &task,
        crate::data::executor::handlers::columnar_resolved_mutation::ColumnarResolvedDelete {
            collection: COMPOSITE,
            pks: &[composite_key("us", 1)],
            system_from: None,
            returning: None,
            rls_filters: &[],
        },
        None,
    );
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    assert_eq!(live_rows(&core, COMPOSITE), 0);
}

#[test]
fn single_key_sql_delete_is_unchanged() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed(
        &mut core,
        SINGLE,
        &single_schema(),
        vec![single_row(1), single_row(2)],
    );
    let task = make_default_task();
    let response = core.execute_columnar_resolved_delete(
        &task,
        crate::data::executor::handlers::columnar_resolved_mutation::ColumnarResolvedDelete {
            collection: SINGLE,
            pks: &[Value::Integer(2)],
            system_from: None,
            returning: None,
            rls_filters: &[],
        },
        None,
    );
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    assert_eq!(live_rows(&core, SINGLE), 1);
    let missing = core.execute_columnar_resolved_delete(
        &task,
        crate::data::executor::handlers::columnar_resolved_mutation::ColumnarResolvedDelete {
            collection: SINGLE,
            pks: &[Value::Integer(2)],
            system_from: None,
            returning: None,
            rls_filters: &[],
        },
        None,
    );
    assert_eq!(
        missing.error_code.as_deref(),
        Some(&ErrorCode::OllpRetryRequired),
        "the SQL path keeps its drift check"
    );
}

fn owner_schema() -> Vec<u8> {
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("owner", ColumnType::String),
    ])
    .expect("schema");
    zerompk::to_msgpack_vec(&schema).expect("encode schema")
}

fn owner_row(id: i64, owner: &str) -> Value {
    Value::Object(HashMap::from([
        ("id".to_string(), Value::Integer(id)),
        ("owner".to_string(), Value::String(owner.to_string())),
    ]))
}

fn owner_write_check(owner: &str) -> RlsWriteCheck {
    let filter = crate::bridge::scan_filter::ScanFilter {
        field: "owner".into(),
        op: nodedb_query::scan_filter::FilterOp::Eq,
        value: Value::String(owner.into()),
        clauses: Vec::new(),
        expr: None,
    };
    RlsWriteCheck::from_injected(zerompk::to_msgpack_vec(&vec![filter]).expect("encode filter"))
}

#[test]
fn sync_delete_enforces_rls_pre_image_per_row_and_fails_closed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed(
        &mut core,
        SINGLE,
        &owner_schema(),
        vec![owner_row(1, "alice"), owner_row(2, "bob")],
    );

    let check = owner_write_check("alice");

    // Uninjected check must fail closed before deleting.
    let pending = sync_delete_with_check(
        &mut core,
        SINGLE,
        &[Value::Integer(1)],
        &prov(1, 1),
        RlsWriteCheck::pending_injection(),
    );
    assert_eq!(pending.status, Status::Error);
    assert!(matches!(
        pending.error_code.as_deref(),
        Some(ErrorCode::Internal { .. })
    ));
    assert_eq!(live_rows(&core, SINGLE), 2);

    // Mixed batch containing a row owned by 'bob' must reject the entire frame without deleting 'alice'.
    let rejected = sync_delete_with_check(
        &mut core,
        SINGLE,
        &[Value::Integer(1), Value::Integer(2)],
        &prov(1, 1),
        check.clone(),
    );
    assert_eq!(rejected.status, Status::Error);
    assert!(matches!(
        rejected.error_code.as_deref(),
        Some(ErrorCode::SyncRejected {
            applied_seq: 1,
            violation: ViolationType::RlsPolicyViolation { .. },
            ..
        })
    ));
    assert_eq!(
        live_rows(&core, SINGLE),
        2,
        "rejected sync delete batch must leave every row intact"
    );

    // Next seq targeting only 'alice' succeeds.
    let ok = sync_delete_with_check(&mut core, SINGLE, &[Value::Integer(1)], &prov(1, 2), check);
    let res = ack(&ok);
    assert_eq!(res.outcome, SyncOutcome::Ack(AckStatus::Applied));
    assert_eq!(res.applied_seq, 2);
    assert_eq!(live_rows(&core, SINGLE), 1);
}

#[test]
fn repeated_key_sync_delete_applies_once_and_consumes_sequence() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed(
        &mut core,
        SINGLE,
        &single_schema(),
        vec![single_row(1), single_row(2)],
    );

    let result = ack(&sync_delete(
        &mut core,
        SINGLE,
        &[Value::Integer(1), Value::Integer(1)],
        &prov(1, 1),
    ));
    assert_eq!(result.outcome, SyncOutcome::Ack(AckStatus::Applied));
    assert_eq!(result.applied_seq, 1);
    assert_eq!(live_rows(&core, SINGLE), 1);
}
