use std::collections::HashMap;

use nodedb_columnar::pk_index::encode_pk;
use nodedb_physical::physical_plan::{
    ColumnarInsertIntent, ColumnarOp, PhysicalPlan, UpdateValue, written_collections,
};
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarImageWalRecord, ColumnarSchema};
use nodedb_types::{
    DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate, SystemTimeScope, Value,
};

use super::*;
use crate::bridge::envelope::{Admission, ExemptReason, Status};
use crate::bridge::scan_filter::{FilterOp, ScanFilter};
use crate::control::wal_replication::transaction_redo::sum_targets::redo_sum_targets;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::columnar_read::ColumnarScanParams;
use crate::data::executor::handlers::columnar_write::ColumnarInsertParams;
use crate::data::executor::handlers::transaction::redo_apply::CommittedRedo;
use crate::data::executor::response_codec::{
    RowContext, decode_payload_value, decode_row_payload_value,
};
use crate::types::Lsn;
use crate::wal::RedoRecord;

const TID: u64 = 1;

fn test_schema() -> ColumnarSchema {
    ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::required("v", ColumnType::Int64),
        ColumnDef::required("note", ColumnType::String),
    ])
    .expect("valid schema")
}

fn schema_bytes() -> Vec<u8> {
    zerompk::to_msgpack_vec(&test_schema()).expect("encode schema")
}

fn coll_key(collection: &str) -> CollKey {
    (
        DatabaseId::DEFAULT,
        TenantId::new(TID),
        collection.to_string(),
    )
}

fn row_obj(id: &str, v: i64, note: &str) -> Value {
    Value::Object(HashMap::from([
        ("id".to_string(), Value::String(id.into())),
        ("v".to_string(), Value::Integer(v)),
        ("note".to_string(), Value::String(note.into())),
    ]))
}

fn stage_task(txn_id: TxnId) -> ExecutionTask {
    let mut req = make_default_task().request;
    req.txn_id = Some(txn_id);
    ExecutionTask::new(req)
}

fn scan_task(txn_id: Option<TxnId>) -> ExecutionTask {
    let mut req = make_default_task().request;
    req.txn_id = txn_id;
    req.admission = Admission::Exempt(ExemptReason::Read);
    ExecutionTask::new(req)
}

fn eq_id_filter(id: &str) -> Vec<u8> {
    zerompk::to_msgpack_vec(&vec![ScanFilter {
        field: "id".to_string(),
        op: FilterOp::Eq,
        value: Value::String(id.into()),
        clauses: Vec::new(),
        expr: None,
    }])
    .expect("encode filter")
}

fn literal_update(col: &str, val: Value) -> (String, UpdateValue) {
    (
        col.to_string(),
        UpdateValue::Literal(nodedb_types::value_to_msgpack(&val).expect("encode update")),
    )
}

fn insert_plan(
    collection: &str,
    row: Value,
    surrogate: u32,
    intent: ColumnarInsertIntent,
    on_conflict_updates: Vec<(String, UpdateValue)>,
) -> PhysicalPlan {
    PhysicalPlan::Columnar(ColumnarOp::Insert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        payload: nodedb_types::value_to_msgpack(&Value::Array(vec![row]))
            .expect("encode row payload"),
        format: "msgpack".into(),
        intent,
        on_conflict_updates,
        surrogates: vec![Surrogate::new(surrogate)],
        schema_bytes: schema_bytes(),
        provenance: None,
        wal_lsn: None,
        system_from: None,
        restored_versions: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
    })
}

fn update_plan(
    collection: &str,
    filters: Vec<u8>,
    updates: Vec<(String, UpdateValue)>,
) -> PhysicalPlan {
    PhysicalPlan::Columnar(ColumnarOp::Update {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        filters,
        updates,
        system_from: None,
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        system_time: SystemTimeScope::Current,
        returning: None,
        rls_filters: Vec::new(),
        assigns_key: false,
    })
}

/// The resolved form of an UPDATE that moves the row at `pk` to the key of
/// `row`, whose surrogate is `new_surrogate`.
fn move_plan(
    collection: &str,
    pk: &str,
    row: (&str, i64, &str),
    new_surrogate: u32,
) -> PhysicalPlan {
    PhysicalPlan::Columnar(ColumnarOp::ResolvedUpdate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        rows: vec![(
            Value::String(pk.into()),
            vec![
                Value::String(row.0.into()),
                Value::Integer(row.1),
                Value::String(row.2.into()),
            ],
        )],
        expected_versions: Vec::new(),
        system_from: None,
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        new_surrogates: vec![Some(Surrogate::new(new_surrogate))],
    })
}

fn delete_plan(collection: &str, filters: Vec<u8>) -> PhysicalPlan {
    PhysicalPlan::Columnar(ColumnarOp::Delete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        filters,
        system_from: None,
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        system_time: SystemTimeScope::Current,
        returning: None,
        rls_filters: Vec::new(),
        limit: None,
    })
}

fn seed_base_row(core: &mut CoreLoop, collection: &str, row: Value, surrogate: u32) {
    let payload = nodedb_types::value_to_msgpack(&Value::Array(vec![row])).expect("payload");
    let sb = schema_bytes();
    let surrogates = [Surrogate::new(surrogate)];
    let resp = core.execute_columnar_insert(
        &make_default_task(),
        ColumnarInsertParams {
            collection,
            payload: &payload,
            format: "msgpack",
            intent: ColumnarInsertIntent::Insert,
            on_conflict_updates: &[],
            surrogates: &surrogates,
            schema_bytes: &sb,
            provenance: None,
            system_from: None,
            restored_versions: &[],
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: &[],
            spatial_undo: None,
        },
    );
    assert_eq!(
        resp.status,
        Status::Ok,
        "seed base row: {:?}",
        resp.error_code
    );
}

fn affected_count(resp: &Response) -> i64 {
    assert_eq!(
        resp.status,
        Status::Ok,
        "unexpected error: {:?}",
        resp.error_code
    );
    match decode_payload_value(resp.payload.as_bytes()).expect("decode affected") {
        Value::Object(map) => match map.get("affected") {
            Some(Value::Integer(n)) => *n,
            other => panic!("missing integer affected field: {other:?}"),
        },
        other => panic!("expected object payload: {other:?}"),
    }
}

fn scan_tuples(
    core: &mut CoreLoop,
    collection: &str,
    txn_id: Option<TxnId>,
) -> Vec<(String, i64, String)> {
    let task = scan_task(txn_id);
    let resp = core.execute_columnar_scan(
        &task,
        ColumnarScanParams {
            collection,
            projection: &[],
            limit: usize::MAX,
            filters: &[],
            rls_filters: &[],
            sort_keys: &[],
            system_time: SystemTimeScope::Current,
            valid_at_ms: None,
            prefilter: None,
            computed_columns: &[],
            txn_id,
        },
    );
    assert_eq!(
        resp.status,
        Status::Ok,
        "scan failed: {:?}",
        resp.error_code
    );
    let rows = match decode_row_payload_value(resp.payload.as_bytes(), RowContext::Flat)
        .expect("decode scan")
    {
        Value::Array(rows) => rows,
        other => panic!("expected row array: {other:?}"),
    };
    let mut out: Vec<(String, i64, String)> = rows
        .into_iter()
        .map(|r| match r {
            Value::Object(m) => {
                let id = match m.get("id") {
                    Some(Value::String(s)) => s.clone(),
                    other => panic!("bad id: {other:?}"),
                };
                let v = match m.get("v") {
                    Some(Value::Integer(n)) => *n,
                    other => panic!("bad v: {other:?}"),
                };
                let note = match m.get("note") {
                    Some(Value::String(s)) => s.clone(),
                    other => panic!("bad note: {other:?}"),
                };
                (id, v, note)
            }
            other => panic!("expected object row: {other:?}"),
        })
        .collect();
    out.sort();
    out
}

fn resolve_and_commit(core: &mut CoreLoop, txn_id: TxnId, plans: &[PhysicalPlan]) -> RedoRecord {
    let task = make_default_task();
    let resolved = core.execute_resolve_txn(&task, TID, txn_id, plans);
    assert_eq!(
        resolved.status,
        Status::Ok,
        "resolve failed: {:?}",
        resolved.error_code
    );
    let redo_bytes = resolved.payload.as_bytes().to_vec();
    let redo = RedoRecord::from_bytes(&redo_bytes).expect("decode redo record");
    let collections = written_collections(plans);
    let sum_targets = redo_sum_targets(plans);
    let mut install_req = task.request.clone();
    install_req.wal_lsn = Some(Lsn::new(txn_id.as_u64()));
    let install_task = ExecutionTask::new(install_req);
    let apply = core.execute_apply_transaction_redo(
        &install_task,
        TID,
        CommittedRedo {
            redo: &redo_bytes,
            collections: &collections,
            sum_targets: &sum_targets,
            pins: &Default::default(),
        },
    );
    assert_eq!(
        apply.status,
        Status::Ok,
        "apply failed: {:?}",
        apply.error_code
    );
    core.drop_overlay_entry(txn_id).expect("drop overlay");
    redo
}

/// Rejects surrogates [1, 1] in the redo: 'A' and 'B' under one surrogate.
/// Mutation: pass `row.matched_surrogate` to `resolve_columnar_write_slot`
/// for a moved row in `stage_columnar_resolved_rows`.
#[test]
fn a_moved_row_and_a_new_row_at_its_old_key_commit_under_two_surrogates() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let coll = "col_move_reinsert";
    seed_base_row(&mut core, coll, row_obj("A", 10, "orig"), 1);

    let txn = TxnId::new(101);
    let st = stage_task(txn);

    let move_op = move_plan(coll, "A", ("B", 20, "orig"), 2);
    assert_eq!(
        affected_count(&core.execute_stage_write(&st, TID, &move_op)),
        1
    );

    // 'A' is inserted again under the surrogate bound to it. Slot 1 holds the
    // tombstone of the moved row, so the new row takes a synthetic slot.
    let reinsert_op = insert_plan(
        coll,
        row_obj("A", 30, "reinserted"),
        1,
        ColumnarInsertIntent::InsertUnique,
        Vec::new(),
    );
    assert_eq!(
        affected_count(&core.execute_stage_write(&st, TID, &reinsert_op)),
        1
    );
    assert_eq!(
        scan_tuples(&mut core, coll, Some(txn)),
        vec![
            ("A".to_string(), 30, "reinserted".to_string()),
            ("B".to_string(), 20, "orig".to_string()),
        ]
    );

    // Follow-up in-txn UPDATE on the collision-remapped row 'A' keeps 'B' untouched.
    let update_reinsert = update_plan(
        coll,
        eq_id_filter("A"),
        vec![literal_update("v", Value::Integer(35))],
    );
    assert_eq!(
        affected_count(&core.execute_stage_write(&st, TID, &update_reinsert)),
        1
    );
    assert_eq!(
        scan_tuples(&mut core, coll, Some(txn)),
        vec![
            ("A".to_string(), 35, "reinserted".to_string()),
            ("B".to_string(), 20, "orig".to_string()),
        ]
    );

    let redo = resolve_and_commit(&mut core, txn, &[move_op, reinsert_op, update_reinsert]);
    assert_eq!(redo.ops.len(), 1);
    let img_rec: ColumnarImageWalRecord =
        zerompk::from_msgpack(&redo.ops[0].payload).expect("decode columnar image record");
    let mut surrogates: Vec<u32> = img_rec.rows.iter().map(|r| r.surrogate).collect();
    surrogates.sort_unstable();
    assert_eq!(surrogates, vec![1, 2]);

    assert_eq!(
        scan_tuples(&mut core, coll, None),
        vec![
            ("A".to_string(), 35, "reinserted".to_string()),
            ("B".to_string(), 20, "orig".to_string()),
        ]
    );
    for (id, v, note) in [("A", 35, "reinserted"), ("B", 20, "orig")] {
        let row = core
            .read_columnar_row_by_pk(&coll_key(coll), &encode_pk(&Value::String(id.into())))
            .expect("read pk")
            .expect("row present after commit");
        assert_eq!(
            row,
            vec![
                Value::String(id.into()),
                Value::Integer(v),
                Value::String(note.into()),
            ]
        );
    }
}

#[test]
fn pk_moving_update_rejects_duplicate_insert_on_new_pk_and_merges_on_conflict() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let coll = "col_move_dup_b";
    seed_base_row(&mut core, coll, row_obj("A", 10, "orig"), 1);

    let txn = TxnId::new(102);
    let st = stage_task(txn);

    let move_op = move_plan(coll, "A", ("B", 10, "orig"), 2);
    assert_eq!(
        affected_count(&core.execute_stage_write(&st, TID, &move_op)),
        1
    );

    // A staged UPDATE moved 'A' onto 'B', so duplicate INSERT 'B' must be rejected.
    for dup_surrogate in [2u32, 1u32] {
        let dup_insert = insert_plan(
            coll,
            row_obj("B", 99, "dup"),
            dup_surrogate,
            ColumnarInsertIntent::InsertUnique,
            Vec::new(),
        );
        let resp = core.execute_stage_write(&st, TID, &dup_insert);
        assert_eq!(resp.status, Status::Error, "duplicate B must fail");
        assert!(
            matches!(
                resp.error_code.as_deref(),
                Some(ErrorCode::RejectedConstraint { constraint, .. }) if constraint == "unique"
            ),
            "unexpected error: {:?}",
            resp.error_code
        );
    }

    // ON CONFLICT DO NOTHING detects staged 'B' and skips.
    let if_absent = insert_plan(
        coll,
        row_obj("B", 99, "dup"),
        3,
        ColumnarInsertIntent::InsertIfAbsent,
        Vec::new(),
    );
    assert_eq!(
        affected_count(&core.execute_stage_write(&st, TID, &if_absent)),
        0
    );

    // ON CONFLICT DO UPDATE resolves staged 'B' by PK and merges cleanly.
    let on_conflict = insert_plan(
        coll,
        row_obj("B", 99, "ignored"),
        4,
        ColumnarInsertIntent::Put,
        vec![literal_update("v", Value::Integer(42))],
    );
    assert_eq!(
        affected_count(&core.execute_stage_write(&st, TID, &on_conflict)),
        1
    );
    assert_eq!(
        scan_tuples(&mut core, coll, Some(txn)),
        vec![("B".to_string(), 42, "orig".to_string())]
    );

    resolve_and_commit(&mut core, txn, &[move_op, on_conflict]);
    assert!(
        core.read_columnar_row_by_pk(&coll_key(coll), &encode_pk(&Value::String("A".into())))
            .expect("read A")
            .is_none(),
        "old key 'A' must not remain after PK move"
    );
    assert_eq!(
        scan_tuples(&mut core, coll, None),
        vec![("B".to_string(), 42, "orig".to_string())]
    );
}

#[test]
fn two_live_base_rows_sharing_one_surrogate_operate_independently_in_txn() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let coll = "col_shared_surr";
    let ck = coll_key(coll);

    let seed_shared = |core: &mut CoreLoop| {
        let mut engine = nodedb_columnar::MutationEngine::new(coll.to_string(), test_schema());
        engine
            .insert_with_surrogate(
                &[
                    Value::String("A".into()),
                    Value::Integer(1),
                    Value::String("first".into()),
                ],
                Surrogate::new(10),
                1,
            )
            .expect("seed A");
        // A store can hold two live rows under surrogate 10.
        engine
            .update(
                &Value::String("A".into()),
                &[
                    Value::String("B".into()),
                    Value::Integer(1),
                    Value::String("first".into()),
                ],
                None,
                2,
            )
            .expect("move A->B");
        engine
            .insert_with_surrogate(
                &[
                    Value::String("A".into()),
                    Value::Integer(2),
                    Value::String("second".into()),
                ],
                Surrogate::new(10),
                3,
            )
            .expect("reuse surrogate 10");
        let shared_count = engine
            .scan_memtable_rows_with_surrogates()
            .filter(|r| matches!(r, Ok((Some(s), _)) if s.as_u32() == 10))
            .count();
        assert_eq!(shared_count, 2, "both live rows share surrogate 10");
        core.columnar_engines.insert(ck.clone(), engine);
    };

    // Part (a): deleting only 'A' in txn must keep sibling 'B' (same surrogate 10) visible.
    seed_shared(&mut core);
    let txn1 = TxnId::new(103);
    let del_a = delete_plan(coll, eq_id_filter("A"));
    assert_eq!(
        affected_count(&core.execute_stage_write(&stage_task(txn1), TID, &del_a)),
        1
    );
    assert_eq!(
        scan_tuples(&mut core, coll, Some(txn1)),
        vec![("B".to_string(), 1, "first".to_string())],
        "sibling row B sharing surrogate 10 must stay visible after deleting A"
    );
    resolve_and_commit(&mut core, txn1, &[del_a]);
    assert_eq!(
        scan_tuples(&mut core, coll, None),
        vec![("B".to_string(), 1, "first".to_string())]
    );

    // Part (b): DML affecting BOTH rows sharing surrogate 10 keeps both distinct.
    let dir2 = tempfile::tempdir().expect("tempdir2");
    let (mut core2, _tx2, _rx2) = make_core_with_dir(dir2.path());
    seed_shared(&mut core2);
    let txn2 = TxnId::new(104);
    let bump_all = update_plan(
        coll,
        Vec::new(),
        vec![literal_update("v", Value::Integer(100))],
    );
    assert_eq!(
        affected_count(&core2.execute_stage_write(&stage_task(txn2), TID, &bump_all)),
        2
    );
    assert_eq!(
        scan_tuples(&mut core2, coll, Some(txn2)),
        vec![
            ("A".to_string(), 100, "second".to_string()),
            ("B".to_string(), 100, "first".to_string()),
        ]
    );
    let redo2 = resolve_and_commit(&mut core2, txn2, &[bump_all]);
    let img2: ColumnarImageWalRecord =
        zerompk::from_msgpack(&redo2.ops[0].payload).expect("decode bump redo");
    assert_eq!(img2.rows.len(), 2);
    assert!(img2.rows.iter().all(|r| r.surrogate == 10));
    assert_eq!(
        scan_tuples(&mut core2, coll, None),
        vec![
            ("A".to_string(), 100, "second".to_string()),
            ("B".to_string(), 100, "first".to_string()),
        ]
    );

    // Deleting both shared-surrogate rows removes both cleanly on commit.
    let txn3 = TxnId::new(105);
    let del_all = delete_plan(coll, Vec::new());
    assert_eq!(
        affected_count(&core2.execute_stage_write(&stage_task(txn3), TID, &del_all)),
        2
    );
    assert!(scan_tuples(&mut core2, coll, Some(txn3)).is_empty());
    resolve_and_commit(&mut core2, txn3, &[del_all]);
    assert!(scan_tuples(&mut core2, coll, None).is_empty());
}
