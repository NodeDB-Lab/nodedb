use nodedb_physical::physical_plan::{
    ColumnarInsertIntent, ColumnarOp, ReturningColumns, ReturningItem, ReturningSpec, UpdateValue,
};
use nodedb_query::scan_filter::{FilterOp, ScanFilter};
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, SystemTimeScope, Value};

use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::response_codec::{RowsPayload, StagedReturningReply};
use crate::engine::document::store::CollectionConfig;
use crate::types::{TenantId, TxnId};

const TID: u64 = 1;
const COLL: &str = "staged_col";

fn decode_staged_reply(payload: &[u8]) -> (u64, RowsPayload) {
    let reply: StagedReturningReply =
        zerompk::from_msgpack(payload).expect("decode StagedReturningReply");
    let rows: RowsPayload = zerompk::from_msgpack(&reply.rows).expect("decode RowsPayload");
    (reply.affected, rows)
}

fn seed_schema() -> Vec<u8> {
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("v", ColumnType::Int64),
    ])
    .expect("schema");
    zerompk::to_msgpack_vec(&schema).expect("encode schema")
}

#[test]
fn staged_update_and_delete_returning_emit_post_and_pre_images() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let mut task = make_default_task();
    let txn = TxnId::new(10);
    task.request.txn_id = Some(txn);

    let rows = vec![
        Value::Object(std::collections::HashMap::from([
            ("id".to_string(), Value::Integer(1)),
            ("v".to_string(), Value::Integer(10)),
        ])),
        Value::Object(std::collections::HashMap::from([
            ("id".to_string(), Value::Integer(2)),
            ("v".to_string(), Value::Integer(20)),
        ])),
    ];
    let insert_plan = crate::bridge::envelope::PhysicalPlan::Columnar(ColumnarOp::Insert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLL),
        payload: nodedb_types::value_to_msgpack(&Value::Array(rows)).expect("payload"),
        format: "msgpack".to_string(),
        intent: ColumnarInsertIntent::Insert,
        on_conflict_updates: Vec::new(),
        surrogates: vec![
            nodedb_types::Surrogate::new(1),
            nodedb_types::Surrogate::new(2),
        ],
        schema_bytes: seed_schema(),
        provenance: None,
        wal_lsn: None,
        system_from: None,
        restored_versions: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
    });
    let ins_resp = core.execute_stage_write(&task, TID, &insert_plan);
    assert_eq!(ins_resp.status, Status::Ok, "{:?}", ins_resp.error_code);

    let star = ReturningSpec {
        columns: ReturningColumns::Star,
        precommit: None,
    };
    let eq_one = zerompk::to_msgpack_vec(&vec![ScanFilter {
        field: "id".to_string(),
        op: FilterOp::Eq,
        value: Value::Integer(1),
        clauses: Vec::new(),
        expr: None,
    }])
    .expect("filter");

    let upd_plan = crate::bridge::envelope::PhysicalPlan::Columnar(ColumnarOp::Update {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLL),
        filters: eq_one.clone(),
        updates: vec![(
            "v".to_string(),
            UpdateValue::Literal(
                nodedb_types::value_to_msgpack(&Value::Integer(111)).expect("val"),
            ),
        )],
        system_from: None,
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        system_time: SystemTimeScope::Current,
        returning: Some(star.clone()),
        rls_filters: Vec::new(),
        assigns_key: false,
    });
    let upd_resp = core.execute_stage_write(&task, TID, &upd_plan);
    assert_eq!(upd_resp.status, Status::Ok, "{:?}", upd_resp.error_code);
    let (affected, upd_rows) = decode_staged_reply(upd_resp.payload.as_bytes());
    assert_eq!(affected, 1);
    assert_eq!(upd_rows.columns, vec!["id", "v"]);
    assert_eq!(upd_rows.rows.len(), 1);
    assert_eq!(upd_rows.rows[0][0].0, Value::Integer(1));
    assert_eq!(upd_rows.rows[0][1].0, Value::Integer(111));

    // Delete both rows with an RLS read filter admitting only id=2.
    let rls_two = zerompk::to_msgpack_vec(&vec![ScanFilter {
        field: "id".to_string(),
        op: FilterOp::Eq,
        value: Value::Integer(2),
        clauses: Vec::new(),
        expr: None,
    }])
    .expect("rls");
    let named = ReturningSpec {
        columns: ReturningColumns::Named(vec![
            ReturningItem::Column {
                name: "id".to_string(),
                alias: None,
            },
            ReturningItem::Column {
                name: "v".to_string(),
                alias: None,
            },
        ]),
        precommit: None,
    };
    let del_plan = crate::bridge::envelope::PhysicalPlan::Columnar(ColumnarOp::Delete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLL),
        filters: Vec::new(),
        system_from: None,
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        system_time: SystemTimeScope::Current,
        returning: Some(named),
        rls_filters: rls_two,
        limit: None,
    });
    let del_resp = core.execute_stage_write(&task, TID, &del_plan);
    assert_eq!(del_resp.status, Status::Ok, "{:?}", del_resp.error_code);
    let (affected, del_rows) = decode_staged_reply(del_resp.payload.as_bytes());
    assert_eq!(affected, 2);
    assert_eq!(del_rows.rows.len(), 1);
    assert_eq!(del_rows.rows[0][0].0, Value::Integer(2));
    assert_eq!(del_rows.rows[0][1].0, Value::Integer(20));

    // Registered empty collection yields 0 affected and empty Returning rows.
    let empty_key = (
        task.request.database_id,
        TenantId::new(TID),
        "empty_staged".to_string(),
    );
    core.doc_configs
        .insert(empty_key, CollectionConfig::new("empty_staged"));
    let empty_del = crate::bridge::envelope::PhysicalPlan::Columnar(ColumnarOp::Delete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "empty_staged"),
        filters: Vec::new(),
        system_from: None,
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        system_time: SystemTimeScope::Current,
        returning: Some(star),
        rls_filters: Vec::new(),
        limit: None,
    });
    let empty_resp = core.execute_stage_write(&task, TID, &empty_del);
    assert_eq!(empty_resp.status, Status::Ok, "{:?}", empty_resp.error_code);
    let (affected, empty_rows) = decode_staged_reply(empty_resp.payload.as_bytes());
    assert_eq!(affected, 0);
    assert!(empty_rows.rows.is_empty());
}
