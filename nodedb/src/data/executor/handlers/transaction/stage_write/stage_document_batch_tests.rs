use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan};
use nodedb_types::{DatabaseId, QualifiedCollection, StorageKey, Surrogate, Value};

use crate::bridge::envelope::{Response, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::doc_format;

const TID: u64 = 1;

fn object(fields: &[(&str, &str)]) -> Vec<u8> {
    let map: std::collections::HashMap<String, Value> = fields
        .iter()
        .map(|(k, v)| ((*k).to_string(), Value::String((*v).to_string())))
        .collect();
    nodedb_types::value_to_msgpack(&Value::Object(map)).expect("encode object")
}

fn seed(core: &mut CoreLoop, collection: &str, surrogate: u32, fields: &[(&str, &str)]) {
    let body = doc_format::canonicalize_document_for_storage(&object(fields));
    core.sparse
        .put(
            DatabaseId::DEFAULT.as_u64(),
            TID,
            collection,
            &StorageKey::for_surrogate(Surrogate::new(surrogate)),
            &body,
            core.bitemporal_ordinal(),
        )
        .expect("seed row");
}

fn field(core: &CoreLoop, collection: &str, surrogate: u32, name: &str) -> Option<Value> {
    let body = core
        .sparse
        .get(
            DatabaseId::DEFAULT.as_u64(),
            TID,
            collection,
            &StorageKey::for_surrogate(Surrogate::new(surrogate)),
        )
        .expect("read row")?;
    match doc_format::decode_document_value(&body).expect("decode row") {
        Value::Object(map) => map.get(name).cloned(),
        _ => None,
    }
}

fn commit(core: &mut CoreLoop, plans: &[PhysicalPlan]) -> Response {
    core.calvin_commit_for_test(&make_default_task(), TID, plans, 1, 100)
}

fn balance_delta(delta: &str) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::ApplyBalanceDelta {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "accounts"),
        document_id: "acc1".to_string(),
        surrogate: Surrogate::new(9),
        column: "balance".to_string(),
        delta: delta.to_string(),
        join_column: "id".to_string(),
        join_value: "acc1".to_string(),
        declared_primary_key: None,
    })
}

/// A Calvin balance move stages the target row with the delta added, and
/// the flush installs it.
#[test]
fn a_calvin_balance_delta_adds_to_the_stored_balance() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed(
        &mut core,
        "accounts",
        9,
        &[("id", "acc1"), ("balance", "10")],
    );

    let response = commit(&mut core, &[balance_delta("5"), balance_delta("-2.5")]);

    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    assert_eq!(
        field(&core, "accounts", 9, "balance"),
        Some(Value::Decimal("12.5".parse().expect("decimal"))),
        "both moves land, the second on the first's staged row"
    );
}

/// A session transaction stages a balance move through `StageWrite`, and
/// its redo record installs the moved balance.
#[test]
fn a_session_balance_delta_commits_through_the_redo_record() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed(
        &mut core,
        "accounts",
        9,
        &[("id", "acc1"), ("balance", "10")],
    );

    let response = core.commit_plans_for_test(
        &make_default_task(),
        TID,
        &[balance_delta("5"), balance_delta("-2.5")],
        100,
    );

    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    assert_eq!(
        field(&core, "accounts", 9, "balance"),
        Some(Value::Decimal("12.5".parse().expect("decimal")))
    );
}

/// A balance move whose target row is absent refuses the transaction
/// rather than dropping the move.
#[test]
fn a_calvin_balance_delta_on_a_missing_target_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());

    let response = commit(&mut core, &[balance_delta("5")]);

    assert_eq!(response.status, Status::Error);
    assert_eq!(field(&core, "accounts", 9, "balance"), None);
}

/// A Calvin batch insert installs every row it staged.
#[test]
fn a_calvin_batch_insert_installs_every_row() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let plan = PhysicalPlan::Document(DocumentOp::BatchInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "orders"),
        documents: vec![
            ("o1".to_string(), object(&[("a", "one")])),
            ("o2".to_string(), object(&[("a", "two")])),
        ],
        if_absent: false,
        surrogates: vec![Surrogate::new(7), Surrogate::new(8)],
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_times: vec![Default::default(); 2],
    });

    let response = commit(&mut core, &[plan]);

    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    assert_eq!(
        field(&core, "orders", 7, "a"),
        Some(Value::String("one".into()))
    );
    assert_eq!(
        field(&core, "orders", 8, "a"),
        Some(Value::String("two".into()))
    );
}

/// A batch insert whose surrogates do not pair with its rows is refused
/// and installs nothing.
#[test]
fn a_calvin_batch_insert_without_a_surrogate_per_row_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let plan = PhysicalPlan::Document(DocumentOp::BatchInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "orders"),
        documents: vec![("o1".to_string(), object(&[("a", "one")]))],
        if_absent: false,
        surrogates: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_times: vec![Default::default()],
    });

    let response = commit(&mut core, &[plan]);

    assert_eq!(response.status, Status::Error);
    assert_eq!(field(&core, "orders", 7, "a"), None);
}

fn batch(rows: &[(&str, u32, &str)], if_absent: bool) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::BatchInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "orders"),
        documents: rows
            .iter()
            .map(|(id, _, a)| (id.to_string(), object(&[("a", *a)])))
            .collect(),
        if_absent,
        surrogates: rows.iter().map(|(_, s, _)| Surrogate::new(*s)).collect(),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_times: vec![Default::default(); rows.len()],
    })
}

/// A Calvin batch row whose key is stored, or named twice by the page,
/// is refused, and the stored row stays.
#[test]
fn a_calvin_batch_insert_refuses_a_duplicate_key() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed(&mut core, "orders", 7, &[("a", "stored")]);

    let stored_dup = commit(&mut core, &[batch(&[("o7", 7, "over")], false)]);
    assert_eq!(stored_dup.status, Status::Error);
    assert_eq!(
        field(&core, "orders", 7, "a"),
        Some(Value::String("stored".into()))
    );

    let page_dup = commit(
        &mut core,
        &[batch(&[("o8", 8, "one"), ("o8", 8, "two")], false)],
    );
    assert_eq!(page_dup.status, Status::Error);
    assert_eq!(field(&core, "orders", 8, "a"), None);
}

/// Under `if_absent` a Calvin batch skips a present key and installs the
/// rest.
#[test]
fn a_calvin_batch_insert_skips_a_present_key_under_if_absent() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed(&mut core, "orders", 7, &[("a", "stored")]);

    let response = commit(
        &mut core,
        &[batch(&[("o7", 7, "over"), ("o9", 9, "new")], true)],
    );

    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    assert_eq!(
        field(&core, "orders", 7, "a"),
        Some(Value::String("stored".into()))
    );
    assert_eq!(
        field(&core, "orders", 9, "a"),
        Some(Value::String("new".into()))
    );
}

/// A Calvin truncate removes every base row of the collection.
#[test]
fn a_calvin_truncate_removes_the_base_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed(&mut core, "orders", 1, &[("a", "one")]);
    seed(&mut core, "orders", 2, &[("a", "two")]);
    let plan = PhysicalPlan::Document(DocumentOp::Truncate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "orders"),
        restart_identity: false,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
    });

    let response = commit(&mut core, &[plan]);

    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    assert_eq!(field(&core, "orders", 1, "a"), None);
    assert_eq!(field(&core, "orders", 2, "a"), None);
}
