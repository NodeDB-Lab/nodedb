use nodedb_columnar::pk_index::encode_pk;
use nodedb_physical::physical_plan::{ColumnarInsertIntent, ColumnarOp, PhysicalPlan};
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate, Value};

use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::types::TenantId;

#[test]
fn committed_flushed_txn_created_columnar_engine_survives_drop() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    core.query_tuning.columnar_flush_threshold = 2;
    let task = make_default_task();
    let tid = task.request.tenant_id.as_u64();
    let collection = "flushed_txn_coll";
    let engine_key = (
        DatabaseId::DEFAULT,
        TenantId::new(tid),
        collection.to_string(),
    );

    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("v", ColumnType::Int64),
    ])
    .expect("valid schema");
    let schema_bytes = zerompk::to_msgpack_vec(&schema).expect("encode schema");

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
    let payload = nodedb_types::value_to_msgpack(&Value::Array(rows)).expect("encode payload");
    let plan = PhysicalPlan::Columnar(ColumnarOp::Insert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        payload,
        format: "msgpack".into(),
        intent: ColumnarInsertIntent::Insert,
        on_conflict_updates: Vec::new(),
        surrogates: vec![Surrogate::new(1), Surrogate::new(2)],
        schema_bytes,
        provenance: None,
        wal_lsn: None,
        system_from: None,
        restored_versions: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
    });

    let resp = core.commit_plans_for_test(&task, tid, &[plan], 55);
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);

    let engine = core
        .columnar_engines
        .get(&engine_key)
        .expect("flushed txn-created columnar engine must survive commit teardown");
    assert!(
        engine.memtable().is_empty(),
        "threshold flush drains the memtable before DropTxnOverlay runs"
    );
    assert!(
        core.columnar_flushed_segments
            .get(&engine_key)
            .is_some_and(|segs| !segs.is_empty()),
        "flushed segments must remain registered"
    );
    for (id, expected_v) in [(1i64, 10i64), (2, 20)] {
        let row = core
            .read_columnar_row_by_pk(&engine_key, &encode_pk(&Value::Integer(id)))
            .expect("read flushed row by PK")
            .expect("committed flushed row must remain readable");
        assert_eq!(row, vec![Value::Integer(id), Value::Integer(expected_v)]);
    }
}
