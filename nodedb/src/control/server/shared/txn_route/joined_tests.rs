use nodedb_physical::physical_plan::RowSource;
use nodedb_physical::physical_task::PostSetOp;
use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate, TenantId};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::types::VShardId;
use crate::wal::WalManager;

fn shared_state(dir: &tempfile::TempDir) -> std::sync::Arc<SharedState> {
    let wal = std::sync::Arc::new(
        WalManager::open_for_testing(&dir.path().join("joined.wal")).expect("wal"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    SharedState::new(dispatcher, wal).expect("state")
}

fn task(plan: PhysicalPlan) -> PhysicalTask {
    PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        plan,
        post_set_op: PostSetOp::None,
        txn_id: None,
    }
}

#[test]
fn autocommit_insert_select_needs_implicit_txn() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = shared_state(&dir);
    let insert_select = task(PhysicalPlan::Document(DocumentOp::InsertSelect {
        target_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "dst"),
        source: RowSource::whole_collection(QualifiedCollection::new(DatabaseId::DEFAULT, "src")),
        returning: None,
        rls_filters: Vec::new(),
    }));
    assert!(statement_needs_implicit_txn(&state, &[insert_select]).expect("classify"));
}

#[test]
fn autocommit_merge_and_update_from_need_implicit_txn() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = shared_state(&dir);
    let dst = QualifiedCollection::new(DatabaseId::DEFAULT, "dst");
    let src = RowSource::whole_collection(QualifiedCollection::new(DatabaseId::DEFAULT, "src"));
    let merge = task(PhysicalPlan::Document(DocumentOp::Merge {
        target_collection: dst.clone(),
        source: src.clone(),
        source_alias: "s".into(),
        target_join_col: "id".into(),
        source_join_col: "id".into(),
        clauses: Vec::new(),
        returning: None,
        resolved_inserts: None,
        resolved_insert_identities: Vec::new(),
        source_rows: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        target_system_time: nodedb_types::SystemTimeScope::Current,
    }));
    let update_from = task(PhysicalPlan::Document(DocumentOp::UpdateFromJoin {
        target_collection: dst,
        source: src,
        source_alias: "s".into(),
        target_join_col: "id".into(),
        source_join_col: "id".into(),
        updates: Vec::new(),
        target_filters: Vec::new(),
        returning: None,
        source_rows: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        target_system_time: nodedb_types::SystemTimeScope::Current,
    }));
    assert!(statement_needs_implicit_txn(&state, &[merge]).expect("merge"));
    assert!(statement_needs_implicit_txn(&state, &[update_from]).expect("update_from"));
}

#[test]
fn plain_point_insert_without_triggers_or_sums_stays_direct() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = shared_state(&dir);
    let point = task(PhysicalPlan::Document(DocumentOp::PointInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "dst"),
        document_id: "k1".into(),
        value: Vec::new(),
        if_absent: false,
        surrogate: Surrogate::new(1),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
    }));
    assert!(!statement_needs_implicit_txn(&state, &[point]).expect("classify"));
}

/// Wrong value: `false`, an autocommit write with no subquery values. Mutation
/// that turns it red: drop `tasks_write_subquery_checked_row` from the route
/// choice.
#[test]
fn a_write_a_subquery_check_judges_needs_implicit_txn() {
    use crate::control::security::catalog::StoredCollection;
    use crate::control::security::catalog::types::CheckConstraintDef;

    let dir = tempfile::tempdir().expect("tempdir");
    let state = shared_state(&dir);
    let mut stored = StoredCollection::stamped_for_test(1, "dst", "owner");
    stored.check_constraints = vec![CheckConstraintDef {
        name: "known".into(),
        check_sql: "NEW.code IN (SELECT code FROM refs)".into(),
        has_subquery: true,
    }];
    state
        .credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &stored)
        .expect("put dst");
    let insert = |collection: &str| {
        task(PhysicalPlan::Document(DocumentOp::BatchInsert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
            documents: vec![("a".into(), Vec::new())],
            if_absent: false,
            surrogates: vec![Surrogate::new(1)],
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            valid_times: vec![Default::default()],
        }))
    };
    assert!(statement_needs_implicit_txn(&state, &[insert("dst")]).expect("checked"));
    assert!(!statement_needs_implicit_txn(&state, &[insert("other")]).expect("plain"));
}
