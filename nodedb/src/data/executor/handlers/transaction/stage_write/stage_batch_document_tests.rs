use nodedb_physical::physical_plan::{DocumentOp, MetaOp, PhysicalPlan};
use nodedb_types::{
    DatabaseId, NativeCell, QualifiedCollection, ReturningColumns, ReturningItem, ReturningSpec,
    StorageKey, Surrogate, Value,
};

use super::*;
use crate::bridge::envelope::Status;
use crate::control::server::shared::sql::staging_predicates::require_affected_count;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::doc_format;
use crate::data::executor::handlers::transaction::overlay::Staged;
use crate::data::executor::response_codec::{ReturningRowsReply, StagedReturningReply};

const TID: u64 = 1;

fn object(id: &str, n: i64) -> Vec<u8> {
    let mut map = std::collections::HashMap::new();
    map.insert("id".to_string(), Value::String(id.to_string()));
    map.insert("n".to_string(), Value::Integer(n));
    nodedb_types::value_to_msgpack(&Value::Object(map)).expect("encode object")
}

fn stage_task(plan: PhysicalPlan, txn_id: TxnId) -> ExecutionTask {
    let mut task = make_default_task();
    task.request.tenant_id = crate::types::TenantId::new(TID);
    task.request.database_id = DatabaseId::DEFAULT;
    task.request.txn_id = Some(txn_id);
    task.request.plan = plan;
    task
}

fn batch_plan(
    collection: &str,
    rows: &[(&str, i64, u32)],
    if_absent: bool,
    returning: Option<ReturningSpec>,
) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::BatchInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        documents: rows
            .iter()
            .map(|(id, n, _)| ((*id).to_string(), object(id, *n)))
            .collect(),
        if_absent,
        surrogates: rows.iter().map(|(_, _, s)| Surrogate::new(*s)).collect(),
        returning,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        valid_times: vec![ValidTimeBounds::ALL_TIME; rows.len()],
    })
}

fn stage_batch(core: &mut CoreLoop, plan: PhysicalPlan, txn_id: TxnId) -> Response {
    let wrapped = PhysicalPlan::Meta(MetaOp::StageWrite {
        plan: Box::new(plan.clone()),
        check_facts: Vec::new(),
    });
    let task = stage_task(wrapped, txn_id);
    core.execute_stage_write(&task, TID, &plan)
}

fn seed_base(core: &mut CoreLoop, collection: &str, id: &str, n: i64, surrogate: u32) {
    let body = doc_format::canonicalize_document_for_storage(&object(id, n));
    core.sparse
        .put(
            DatabaseId::DEFAULT.as_u64(),
            TID,
            collection,
            &StorageKey::for_surrogate(Surrogate::new(surrogate)),
            &body,
            core.bitemporal_ordinal(),
        )
        .expect("seed base row");
}

#[test]
fn stages_batch_into_txn_overlay_and_returns_count() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let txn_id = TxnId::new(10);
    let plan = batch_plan("orders", &[("o1", 1, 11), ("o2", 2, 12)], false, None);

    let resp = stage_batch(&mut core, plan, txn_id);
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    assert_eq!(
        require_affected_count(resp.payload.as_ref()).expect("affected count"),
        2
    );

    let coll_key = (
        DatabaseId::DEFAULT,
        crate::types::TenantId::new(TID),
        "orders".to_string(),
    );
    let overlay = core.txn_overlays.get(&txn_id).expect("overlay created");
    assert!(matches!(
        overlay.get(&coll_key, 11).expect("read 11").as_deref(),
        Some(Staged::Put(_))
    ));
    assert!(matches!(
        overlay.get(&coll_key, 12).expect("read 12").as_deref(),
        Some(Staged::Put(_))
    ));
}

#[test]
fn returning_projects_staged_rows_in_batch_order() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let txn_id = TxnId::new(11);
    let returning = Some(ReturningSpec {
        columns: ReturningColumns::Named(vec![
            ReturningItem::Column {
                name: "id".into(),
                alias: None,
            },
            ReturningItem::Column {
                name: "n".into(),
                alias: None,
            },
        ]),
        precommit: None,
    });
    let plan = batch_plan("orders", &[("b", 20, 21), ("a", 10, 22)], false, returning);

    let resp = stage_batch(&mut core, plan, txn_id);
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    let reply: StagedReturningReply =
        zerompk::from_msgpack(resp.payload.as_ref()).expect("decode staged returning reply");
    assert_eq!(reply.affected, 2);
    let rows: ReturningRowsReply =
        zerompk::from_msgpack(&reply.rows).expect("decode returning rows payload");
    assert_eq!(rows.columns, vec!["id".to_string(), "n".to_string()]);
    assert_eq!(
        rows.rows,
        vec![
            vec![
                NativeCell(Value::String("b".into())),
                NativeCell(Value::Integer(20)),
            ],
            vec![
                NativeCell(Value::String("a".into())),
                NativeCell(Value::Integer(10)),
            ],
        ]
    );
}

#[test]
fn duplicate_pk_against_base_or_intra_batch_fails_unless_if_absent() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed_base(&mut core, "orders", "o1", 1, 11);

    let base_dup = stage_batch(
        &mut core,
        batch_plan("orders", &[("o1", 2, 11)], false, None),
        TxnId::new(12),
    );
    assert_eq!(base_dup.status, Status::Error);

    let intra_dup = stage_batch(
        &mut core,
        batch_plan("orders", &[("o2", 1, 12), ("o2", 2, 12)], false, None),
        TxnId::new(13),
    );
    assert_eq!(intra_dup.status, Status::Error);

    let skipped = stage_batch(
        &mut core,
        batch_plan("orders", &[("o1", 99, 11), ("o3", 3, 13)], true, None),
        TxnId::new(14),
    );
    assert_eq!(skipped.status, Status::Ok, "{:?}", skipped.error_code);
    assert_eq!(
        require_affected_count(skipped.payload.as_ref()).expect("count"),
        1
    );
}

#[test]
fn validates_vector_lengths_and_bound_surrogates_before_staging() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let txn_id = TxnId::new(15);

    let bad_surrogates = PhysicalPlan::Document(DocumentOp::BatchInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "orders"),
        documents: vec![("o1".into(), object("o1", 1))],
        if_absent: false,
        surrogates: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        valid_times: vec![ValidTimeBounds::ALL_TIME],
    });
    assert_eq!(
        stage_batch(&mut core, bad_surrogates, txn_id).status,
        Status::Error
    );

    let bad_valid_times = PhysicalPlan::Document(DocumentOp::BatchInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "orders"),
        documents: vec![("o1".into(), object("o1", 1))],
        if_absent: false,
        surrogates: vec![Surrogate::new(20)],
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        valid_times: Vec::new(),
    });
    assert_eq!(
        stage_batch(&mut core, bad_valid_times, txn_id).status,
        Status::Error
    );

    let unbound = batch_plan("orders", &[("o1", 1, 21), ("o2", 2, 0)], false, None);
    assert_eq!(
        stage_batch(&mut core, unbound, txn_id).status,
        Status::Error
    );
    let coll = (
        DatabaseId::DEFAULT,
        nodedb_types::TenantId::new(TID),
        "orders".to_string(),
    );
    assert!(
        core.txn_overlays
            .get(&txn_id)
            .is_none_or(|ov| ov.get(&coll, 21).expect("overlay get").is_none()),
        "unbound second row refuses before first row enters overlay"
    );
}
