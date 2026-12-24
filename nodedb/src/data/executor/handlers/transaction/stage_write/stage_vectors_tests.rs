use std::collections::HashMap;

use nodedb_physical::physical_plan::{
    ColumnarInsertIntent, ColumnarOp, DocumentOp, KvDeclaredColumns,
};
use nodedb_types::columnar::{ColumnDef, ColumnType};
use nodedb_types::{QualifiedCollection, RlsWriteCheck, Surrogate};

use super::*;
use crate::bridge::envelope::{ErrorCode, Response, Status};
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::task::ExecutionTask;

const TID: u64 = 1;
const COLL: &str = "c";

fn collection() -> QualifiedCollection {
    QualifiedCollection::new(DatabaseId::DEFAULT, COLL)
}

fn row(id: &str, vector: Value) -> Value {
    Value::Object(HashMap::from([
        ("id".to_string(), Value::String(id.into())),
        ("v".to_string(), vector),
    ]))
}

fn floats(width: usize) -> Value {
    Value::Array(vec![Value::Float(1.0); width])
}

fn document(id: &str, surrogate: u32, vector: Value) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::PointInsert {
        collection: collection(),
        document_id: id.to_string(),
        value: nodedb_types::value_to_msgpack(&row(id, vector)).expect("encode row"),
        if_absent: false,
        surrogate: Surrogate::new(surrogate),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
    })
}

fn columnar(id: &str, surrogate: u32, vector: Value) -> PhysicalPlan {
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("v", ColumnType::Vector(2)),
    ])
    .expect("schema");
    PhysicalPlan::Columnar(ColumnarOp::Insert {
        collection: collection(),
        payload: nodedb_types::value_to_msgpack(&Value::Array(vec![row(id, vector)]))
            .expect("encode payload"),
        format: "msgpack".into(),
        intent: ColumnarInsertIntent::Insert,
        on_conflict_updates: Vec::new(),
        surrogates: vec![Surrogate::new(surrogate)],
        schema_bytes: zerompk::to_msgpack_vec(&schema).expect("encode schema"),
        provenance: None,
        wal_lsn: None,
        system_from: None,
        restored_versions: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
    })
}

fn kv(id: &str, surrogate: u32, vector: Value) -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::Put {
        collection: collection(),
        declared_columns: KvDeclaredColumns::none(),
        key: id.as_bytes().to_vec(),
        value: nodedb_types::value_to_msgpack(&row(id, vector)).expect("encode row"),
        ttl_ms: 0,
        surrogate: Surrogate::new(surrogate),
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
    })
}

/// Register an index on `v`, with the declared width `dim` when it has one.
fn register(core: &mut CoreLoop, dim: Option<usize>) {
    let key = CoreLoop::vector_index_key(0, TID, COLL, "v");
    core.vector_params.insert(key.clone(), Default::default());
    if let Some(dim) = dim {
        core.declared_dims.insert(key, dim);
    }
}

fn stage(core: &mut CoreLoop, txn: u64, plan: &PhysicalPlan) -> Response {
    let mut request = make_default_task().request;
    request.txn_id = Some(TxnId::new(txn));
    core.execute_stage_write(&ExecutionTask::new(request), TID, plan)
}

fn assert_refused(response: &Response, engine: &str) {
    assert_eq!(response.status, Status::Error, "{engine} staged the row");
    assert!(
        matches!(
            response.error_code.as_deref(),
            Some(ErrorCode::DataException { .. })
        ),
        "{engine}: {:?}",
        response.error_code
    );
}

type PlanFor = fn(&str, u32, Value) -> PhysicalPlan;

/// Wrong outcome: the statement stages the row and the install refuses it
/// after COMMIT. Mutation that turns it red: drop `check_staged_vectors` from
/// `check_staged_index_cells`.
#[test]
fn a_vector_its_index_refuses_fails_at_the_statement() {
    let engines: [(&str, PlanFor, usize); 3] = [
        ("schemaless", document, 2),
        // The column holds two floats and the index takes three.
        ("columnar", columnar, 3),
        ("kv", kv, 2),
    ];
    for (engine, plan, dim) in engines {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _req, _resp) = make_core_with_dir(dir.path());
        register(&mut core, Some(dim));
        let refused_width = if dim == 3 { 2 } else { 1 };
        let refused = stage(&mut core, 7, &plan("a", 1, floats(refused_width)));
        assert_refused(&refused, engine);
        // The refused statement leaves nothing staged.
        let coll_key = (DatabaseId::DEFAULT, TenantId::new(TID), COLL.to_string());
        let staged = core
            .txn_overlays
            .get(&TxnId::new(7))
            .map_or(0, |overlay| overlay.iter_for_collection(&coll_key).count());
        assert_eq!(staged, 0, "{engine}");
    }
}

#[test]
fn a_vector_of_the_declared_width_and_null_commit() {
    let engines: [(&str, PlanFor); 3] =
        [("schemaless", document), ("columnar", columnar), ("kv", kv)];
    for (engine, plan) in engines {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _req, _resp) = make_core_with_dir(dir.path());
        register(&mut core, Some(2));
        let plans = [plan("a", 1, floats(2)), plan("b", 2, Value::Null)];
        let committed = core.commit_plans_for_test(&make_default_task(), TID, &plans, 100);
        assert_eq!(
            committed.status,
            Status::Ok,
            "{engine}: {:?}",
            committed.error_code
        );
    }
}

/// Wrong outcome: both rows stage and the install refuses the second. Mutation
/// that turns it red: `earlier_staged_width` answers `None`.
#[test]
fn staged_rows_share_one_width_when_the_index_fixes_none() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    register(&mut core, None);
    assert_eq!(
        stage(&mut core, 7, &document("a", 1, floats(2))).status,
        Status::Ok
    );
    assert_refused(
        &stage(&mut core, 7, &document("b", 2, floats(3))),
        "schemaless",
    );
    assert_eq!(
        stage(&mut core, 7, &document("c", 3, floats(2))).status,
        Status::Ok
    );
}
