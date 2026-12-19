// SPDX-License-Identifier: BUSL-1.1

//! Equivalence between streamed validate + spilled batched install,
//! whole-record install, and whole-record WAL replay for a spilled
//! transaction whose columnar and vector-primary writes split across bounded
//! resolve parts.

use std::collections::HashMap;

use nodedb_physical::physical_plan::{
    ColumnarInsertIntent, ColumnarOp, PhysicalPlan, ResolvedTxnPart, UpdateValue,
    VectorDirectWriteIntent, VectorOp, VectorWriteTargets,
};
use nodedb_query::scan_filter::{FilterOp, ScanFilter};
use nodedb_types::columnar::{
    COLUMNAR_IMAGE_KIND, ColumnDef, ColumnType, ColumnarImageWalRecord, ColumnarSchema,
};
use nodedb_types::{
    DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate, TenantId, Value, VectorQuantization,
    VectorStorageDtype,
};
use nodedb_wal::record::{RecordType, WalRecordArgs};

use crate::bridge::envelope::{ErrorCode, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::make_default_task;
use crate::data::executor::handlers::columnar_write::ColumnarInsertParams;
use crate::data::executor::handlers::transaction::overlay_gauge::txn_spill_dir;
use crate::data::executor::handlers::transaction::resolve::PartRequest;
use crate::data::executor::handlers::vector_upsert::VectorDirectUpsertParams;
use crate::types::TxnId;
use crate::wal::RedoRecord;
use crate::wal::redo::frame::lists_record;

use super::super::stream_validate::tests::{LSN, TID, framed, hold, plain_core};
use super::super::test_commit::failing_install_sub_record;
use super::equivalence_tests::{assert_no_install_rows, install_batched_at, install_whole};

const COL: &str = "events";
const VP: &str = "vp";
const VP_FIELD: &str = "emb";
const MAX_PART_BYTES: u64 = 400;

fn col_schema() -> ColumnarSchema {
    ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::required("tag", ColumnType::Int64),
        ColumnDef::nullable("v", ColumnType::Int64),
    ])
    .expect("valid columnar schema")
}

fn col_row_obj(id: &str, tag: i64, v: i64) -> Value {
    Value::Object(HashMap::from([
        ("id".to_string(), Value::String(id.into())),
        ("tag".to_string(), Value::Integer(tag)),
        ("v".to_string(), Value::Integer(v)),
    ]))
}

fn vp_sidecar(tag: &str, seq: i64) -> Vec<u8> {
    let pad = format!("{tag}_padding_0123456789abcdef0123456789abcdef0123456789abcdef");
    let map = std::collections::BTreeMap::from([
        ("tag".to_string(), Value::String(pad)),
        ("seq".to_string(), Value::Integer(seq)),
    ]);
    zerompk::to_msgpack_vec(&map).expect("encode sidecar")
}

fn seed_spilled_targets(core: &mut CoreLoop) {
    let schema_bytes = zerompk::to_msgpack_vec(&col_schema()).expect("encode schema");
    let base_rows: Vec<Value> = [
        (1, "a", 1, 1),
        (2, "b", 2, 2),
        (3, "d3", 3, 3),
        (4, "d4", 4, 4),
        (5, "d5", 5, 5),
        (6, "d6", 6, 6),
        (7, "keep7", 7, 7),
        (8, "keep8", 8, 8),
    ]
    .into_iter()
    .map(|(_, id, tag, v)| col_row_obj(id, tag, v))
    .collect();
    let surrogates: Vec<Surrogate> = (1..=8).map(Surrogate::new).collect();
    let payload = nodedb_types::value_to_msgpack(&Value::Array(base_rows)).expect("encode rows");
    let resp = core.execute_columnar_insert(
        &make_default_task(),
        ColumnarInsertParams {
            collection: COL,
            payload: &payload,
            format: "msgpack",
            intent: ColumnarInsertIntent::Insert,
            on_conflict_updates: &[],
            surrogates: &surrogates,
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
    assert_eq!(resp.status, Status::Ok, "seed columnar: {resp:?}");

    let task = make_default_task();
    for s in 101..=105u32 {
        let sidecar = vp_sidecar(&format!("base_{s}"), i64::from(s));
        let vector = [s as f32, 0.5, 1.5, 2.5];
        let resp = core.execute_vector_direct_upsert(VectorDirectUpsertParams {
            task: &task,
            tid: TID,
            collection: VP,
            field: VP_FIELD,
            surrogate: Surrogate::new(s),
            vector: &vector,
            payload: &sidecar,
            quantization: VectorQuantization::None,
            storage_dtype: VectorStorageDtype::F32,
            payload_indexes: &[],
            intent: VectorDirectWriteIntent::Upsert,
            on_conflict_updates: &[],
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: &[],
        });
        assert_eq!(resp.status, Status::Ok, "seed vp: {resp:?}");
    }
}

fn filter_bytes(filters: Vec<ScanFilter>) -> Vec<u8> {
    zerompk::to_msgpack_vec(&filters).expect("encode filters")
}

fn lit(v: Value) -> UpdateValue {
    UpdateValue::Literal(nodedb_types::value_to_msgpack(&v).expect("encode literal"))
}

fn build_spilled_redo() -> RedoRecord {
    let mut scratch = hold(plain_core);
    seed_spilled_targets(&mut scratch.core);
    scratch.core.query_tuning.max_txn_overlay_bytes = 0;

    let txn = TxnId::new(LSN);
    let mut stage_task = make_default_task();
    stage_task.request.txn_id = Some(txn);

    let swap_a = PhysicalPlan::Columnar(ColumnarOp::Update {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, COL),
        filters: filter_bytes(vec![ScanFilter {
            field: "tag".to_string(),
            op: FilterOp::Eq,
            value: Value::Integer(1),
            clauses: Vec::new(),
            expr: None,
        }]),
        updates: vec![
            ("id".to_string(), lit(Value::String("b".into()))),
            ("v".to_string(), lit(Value::Integer(10))),
        ],
        system_from: None,
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        system_time: nodedb_types::SystemTimeScope::Current,
        returning: None,
        rls_filters: Vec::new(),
    });
    let swap_b = PhysicalPlan::Columnar(ColumnarOp::Update {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, COL),
        filters: filter_bytes(vec![ScanFilter {
            field: "tag".to_string(),
            op: FilterOp::Eq,
            value: Value::Integer(2),
            clauses: Vec::new(),
            expr: None,
        }]),
        updates: vec![
            ("id".to_string(), lit(Value::String("a".into()))),
            ("v".to_string(), lit(Value::Integer(20))),
        ],
        system_from: None,
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        system_time: nodedb_types::SystemTimeScope::Current,
        returning: None,
        rls_filters: Vec::new(),
    });
    let col_delete = PhysicalPlan::Columnar(ColumnarOp::Delete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, COL),
        filters: filter_bytes(vec![
            ScanFilter {
                field: "tag".to_string(),
                op: FilterOp::Gte,
                value: Value::Integer(3),
                clauses: Vec::new(),
                expr: None,
            },
            ScanFilter {
                field: "tag".to_string(),
                op: FilterOp::Lte,
                value: Value::Integer(6),
                clauses: Vec::new(),
                expr: None,
            },
        ]),
        system_from: None,
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        system_time: nodedb_types::SystemTimeScope::Current,
        returning: None,
        rls_filters: Vec::new(),
        limit: None,
    });
    let inserted_rows: Vec<Value> = (9..=20i64)
        .map(|n| col_row_obj(&format!("ins_{n:02}"), n, n * 10))
        .collect();
    let col_insert = PhysicalPlan::Columnar(ColumnarOp::Insert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, COL),
        payload: nodedb_types::value_to_msgpack(&Value::Array(inserted_rows)).expect("encode ins"),
        format: "msgpack".to_string(),
        intent: ColumnarInsertIntent::Insert,
        on_conflict_updates: Vec::new(),
        surrogates: (9..=20u32).map(Surrogate::new).collect(),
        schema_bytes: zerompk::to_msgpack_vec(&col_schema()).expect("encode schema"),
        provenance: None,
        wal_lsn: None,
        system_from: None,
        restored_versions: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
    });
    let vp_delete = PhysicalPlan::Vector(VectorOp::DirectDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, VP),
        field: VP_FIELD.to_string(),
        targets: VectorWriteTargets::Surrogates((101..=104).map(Surrogate::new).collect()),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
    });

    let mut plans = vec![swap_a, swap_b, col_delete, col_insert, vp_delete];
    for s in 105..=114u32 {
        plans.push(PhysicalPlan::Vector(VectorOp::DirectUpsert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, VP),
            field: VP_FIELD.to_string(),
            surrogate: Surrogate::new(s),
            pk_bytes: format!("vp_{s}").into_bytes(),
            vector: vec![s as f32, 1.0, 2.0, 3.0],
            payload: vp_sidecar(&format!("next_{s}"), i64::from(s) * 10),
            quantization: VectorQuantization::None,
            storage_dtype: VectorStorageDtype::F32,
            payload_indexes: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
            on_conflict_updates: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
        }));
    }

    for plan in &plans {
        let resp = scratch.core.execute_stage_write(&stage_task, TID, plan);
        assert_eq!(resp.status, Status::Ok, "stage failed: {resp:?}");
    }
    let spill = txn_spill_dir(&scratch.core.data_dir, scratch.core.core_id, txn);
    assert!(
        spill.is_dir(),
        "expected spilled overlay in {}",
        spill.display()
    );

    let resolve_task = make_default_task();
    let mut joined = Vec::new();
    let mut part_idx = 0u32;
    loop {
        let slice = if part_idx == 0 { plans.as_slice() } else { &[] };
        let resp = scratch.core.execute_resolve_txn_part(
            &resolve_task,
            TID,
            PartRequest {
                txn_id: txn,
                part: part_idx,
                max_part_bytes: MAX_PART_BYTES,
            },
            slice,
        );
        assert_eq!(resp.status, Status::Ok, "resolve part {part_idx}: {resp:?}");
        let part: ResolvedTxnPart =
            zerompk::from_msgpack(resp.payload.as_bytes()).expect("decode part");
        assert!(
            part.bytes.len() <= MAX_PART_BYTES as usize,
            "part {} was {} bytes",
            part_idx,
            part.bytes.len()
        );
        joined.extend_from_slice(&part.bytes);
        part_idx += 1;
        if part.done {
            break;
        }
    }
    assert!(part_idx > 4, "expected many resolve parts, got {part_idx}");
    scratch.core.drop_overlay_entry(txn).expect("drop overlay");

    let redo = lists_record(&joined).expect("decode joined resolve parts");
    let col_chunks = redo
        .ops
        .iter()
        .filter(|op| {
            zerompk::from_msgpack::<ColumnarImageWalRecord>(&op.payload)
                .is_ok_and(|rec| rec.kind == COLUMNAR_IMAGE_KIND)
        })
        .count();
    let vp_chunks = redo
        .ops
        .iter()
        .filter(|op| op.record_type == RecordType::VectorResolvedDirectWrite as u32)
        .count();
    assert!(
        col_chunks >= 4,
        "expected split columnar chunks, got {col_chunks}"
    );
    assert!(vp_chunks >= 3, "expected split vp chunks, got {vp_chunks}");
    redo
}

#[derive(Debug, PartialEq)]
struct StateDigest {
    columnar: Vec<(u32, Vec<Value>)>,
    vectors: Vec<(u32, Option<Vec<f32>>, Option<Value>)>,
}

fn state_digest(core: &CoreLoop) -> StateDigest {
    let col_key = (DatabaseId::DEFAULT, TenantId::new(TID), COL.to_string());
    let mut columnar: Vec<(u32, Vec<Value>)> = core
        .columnar_engines
        .get(&col_key)
        .map(|engine| {
            engine
                .scan_memtable_rows_with_surrogates()
                .map(|r| r.expect("read columnar"))
                .filter_map(|(s, vals)| s.map(|s| (s.as_u32(), vals)))
                .collect()
        })
        .unwrap_or_default();
    columnar.sort_by_key(|(s, _)| *s);

    let vp_key = CoreLoop::vector_index_key(0, TID, VP, VP_FIELD);
    let coll = core.vector_collections.get(&vp_key);
    let vectors = (101..=114u32)
        .map(|s| {
            let sur = Surrogate::new(s);
            let vec = coll.and_then(|c| c.vector_for_surrogate(sur));
            let sidecar = if vec.is_some() {
                core.vector_sidecar_bytes(0, TID, VP, sur)
                    .expect("sidecar")
                    .map(|b| nodedb_types::value_from_msgpack(&b).expect("decode sidecar"))
            } else {
                None
            };
            (s, vec, sidecar)
        })
        .collect();

    StateDigest { columnar, vectors }
}

#[test]
fn spilled_columnar_and_vector_primary_batched_install_matches_whole_and_wal_replay() {
    let redo = build_spilled_redo();
    let collections = vec![COL.to_string(), VP.to_string()];

    let mut whole = hold(plain_core);
    seed_spilled_targets(&mut whole.core);
    let whole_resp = install_whole(&mut whole.core, &redo, &[], &collections);
    assert_eq!(whole_resp.status, Status::Ok, "{:?}", whole_resp.error_code);

    let mut batched = hold(plain_core);
    seed_spilled_targets(&mut batched.core);
    let batched_resp = install_batched_at(&mut batched, &redo, &[], &collections, 0);
    assert_eq!(
        batched_resp.status,
        Status::Ok,
        "{:?}",
        batched_resp.error_code
    );
    assert_no_install_rows(&batched.core);

    let mut replayed = hold(plain_core);
    seed_spilled_targets(&mut replayed.core);
    let reference = replayed.wal.write(&framed(&redo, &[], &[]));
    let marker = reference.marker(None, None, Vec::new()).expect("marker");
    let marker_record = nodedb_wal::WalRecord::new(WalRecordArgs {
        record_type: RecordType::TransactionRedo as u32,
        lsn: LSN,
        tenant_id: TID,
        vshard_id: 0,
        database_id: DatabaseId::DEFAULT.as_u64(),
        payload: marker.to_bytes().expect("encode marker"),
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("wal record");
    replayed
        .core
        .replay_transaction_redo_wal(
            std::slice::from_ref(&marker_record),
            1,
            &nodedb_wal::TombstoneSet::new(),
        )
        .expect("wal replay");

    let expected = state_digest(&whole.core);
    assert_eq!(state_digest(&batched.core), expected);
    assert_eq!(state_digest(&replayed.core), expected);
    // Verify PK swap and deletes applied cleanly.
    assert_eq!(expected.columnar.len(), 16);
    assert_eq!(
        expected.columnar[0],
        (
            1,
            vec![
                Value::String("b".into()),
                Value::Integer(1),
                Value::Integer(10)
            ]
        )
    );
    assert_eq!(
        expected.columnar[1],
        (
            2,
            vec![
                Value::String("a".into()),
                Value::Integer(2),
                Value::Integer(20)
            ]
        )
    );
    for (s, vec, _) in &expected.vectors {
        if *s <= 104 {
            assert!(vec.is_none(), "deleted vp surrogate {s} remained");
        } else {
            assert!(vec.is_some(), "missing vp surrogate {s}");
        }
    }
}

#[test]
fn spilled_columnar_and_vector_primary_late_failure_rolls_back_alike() {
    let mut redo = build_spilled_redo();
    redo.ops.push(failing_install_sub_record());
    let collections = vec![COL.to_string(), VP.to_string()];

    let mut whole = hold(plain_core);
    seed_spilled_targets(&mut whole.core);
    let before = state_digest(&whole.core);

    let mut batched = hold(plain_core);
    seed_spilled_targets(&mut batched.core);

    let whole_resp = install_whole(&mut whole.core, &redo, &[], &collections);
    let batched_resp = install_batched_at(&mut batched, &redo, &[], &collections, 0);
    assert_eq!(whole_resp.status, Status::Error);
    assert_eq!(batched_resp.status, Status::Error);
    assert!(
        matches!(
            whole_resp.error_code.as_deref(),
            Some(ErrorCode::RetryableRefusal { .. })
        ),
        "expected RetryableRefusal, got {:?}",
        whole_resp.error_code
    );
    assert_eq!(batched_resp.error_code, whole_resp.error_code);
    assert!(!whole.core.fail_stop.is_stopped());
    assert!(!batched.core.fail_stop.is_stopped());
    assert_eq!(state_digest(&whole.core), before);
    assert_eq!(state_digest(&batched.core), before);
    assert_no_install_rows(&batched.core);
}
