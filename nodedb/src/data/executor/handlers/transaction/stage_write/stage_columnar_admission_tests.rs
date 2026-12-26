use std::collections::HashMap;

use nodedb_physical::physical_plan::{ColumnarInsertIntent, ColumnarOp, PhysicalPlan, UpdateValue};
use nodedb_types::columnar::{ColumnDef, ColumnType};
use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate, SystemTimeScope};

use super::*;
use crate::bridge::envelope::{Response, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::task::ExecutionTask;
use crate::types::TxnId;

const TID: u64 = 1;

fn schema(column_type: ColumnType) -> ColumnarSchema {
    ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("v", column_type),
    ])
    .expect("schema")
}

fn insert(column_type: ColumnType, id: &str, surrogate: u32, value: &str) -> PhysicalPlan {
    let row = Value::Object(HashMap::from([
        ("id".to_string(), Value::String(id.into())),
        ("v".to_string(), Value::String(value.into())),
    ]));
    PhysicalPlan::Columnar(ColumnarOp::Insert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        payload: nodedb_types::value_to_msgpack(&Value::Array(vec![row])).expect("payload"),
        format: "msgpack".into(),
        intent: ColumnarInsertIntent::Insert,
        on_conflict_updates: Vec::new(),
        surrogates: vec![Surrogate::new(surrogate)],
        schema_bytes: zerompk::to_msgpack_vec(&schema(column_type)).expect("schema bytes"),
        provenance: None,
        wal_lsn: None,
        system_from: None,
        restored_versions: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
    })
}

fn update(value: &str) -> PhysicalPlan {
    let value = nodedb_types::value_to_msgpack(&Value::String(value.into())).expect("literal");
    PhysicalPlan::Columnar(ColumnarOp::Update {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        filters: Vec::new(),
        updates: vec![("v".to_string(), UpdateValue::Literal(value))],
        system_from: None,
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        system_time: SystemTimeScope::Current,
        returning: None,
        rls_filters: Vec::new(),
        assigns_key: false,
    })
}

fn stage(core: &mut CoreLoop, plan: &PhysicalPlan) -> Response {
    let mut request = make_default_task().request;
    request.txn_id = Some(TxnId::new(7));
    core.execute_stage_write(&ExecutionTask::new(request), TID, plan)
}

fn cases() -> Vec<(ColumnType, &'static str, &'static str)> {
    vec![
        (ColumnType::Json, "{\"a\":1}", "x"),
        (
            ColumnType::Uuid,
            "01234567-89ab-cdef-0123-456789abcdef",
            "nope",
        ),
        (ColumnType::Ulid, "01ARZ3NDEKTSV4RRFFQ69G5FAV", "nope"),
        (ColumnType::Range, "[1,5)", "nope"),
        (ColumnType::Geometry, "POINT(1 2)", "nonsense"),
    ]
}

/// Wrong outcome: the row stages and the install refuses it after COMMIT.
/// Mutation that turns it red: `check_installable_rows` without
/// `admission.check`.
#[test]
fn a_value_its_column_cannot_store_fails_at_the_insert() {
    for (column_type, good, bad) in cases() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _req, _resp) = make_core_with_dir(dir.path());
        let refused = stage(&mut core, &insert(column_type, "a", 1, bad));
        assert_eq!(refused.status, Status::Error, "{column_type:?} staged");
        let plans = [insert(column_type, "a", 1, good)];
        let committed = core.commit_plans_for_test(&make_default_task(), TID, &plans, 100);
        assert_eq!(
            committed.status,
            Status::Ok,
            "{column_type:?}: {:?}",
            committed.error_code
        );
    }
}

/// The post-image of an UPDATE passes the same check.
#[test]
fn a_value_its_column_cannot_store_fails_at_the_update() {
    for (column_type, good, bad) in cases() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _req, _resp) = make_core_with_dir(dir.path());
        let staged = stage(&mut core, &insert(column_type, "a", 1, good));
        assert_eq!(staged.status, Status::Ok, "{:?}", staged.error_code);
        let refused = stage(&mut core, &update(bad));
        assert_eq!(refused.status, Status::Error, "{column_type:?} staged");
    }
}
