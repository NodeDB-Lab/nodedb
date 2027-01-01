use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::catalog::StoredCollection;
use crate::wal::WalManager;
use nodedb_physical::physical_plan::{PhysicalPlan, QueryOp};
use nodedb_types::QualifiedCollection;

#[tokio::test]
async fn right_side_join_of_live_clone_is_detected_and_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = std::sync::Arc::new(
        WalManager::open_for_testing(&dir.path().join("clone-join.wal")).expect("wal"),
    );
    let (dispatcher, _sides) = Dispatcher::new(1, 4);
    let state = SharedState::new(dispatcher, wal).expect("state");

    let db_id = DatabaseId::new(2);
    let tenant_id = TenantId::new(1);
    let mut plain_left = StoredCollection::stamped_for_test(1, "orders", "alice");
    plain_left.database_id = db_id;
    state
        .credentials
        .catalog()
        .put_collection(db_id, &plain_left)
        .expect("put plain_left");

    let mut cloned_right = StoredCollection::stamped_for_test(1, "users_clone", "alice");
    cloned_right.database_id = db_id;
    cloned_right.cloned_from = Some(CloneOrigin {
        source_database: DatabaseId::new(1),
        source_collection: "users".into(),
        as_of_lsn: Lsn::new(10),
        clone_created_at: Lsn::new(0),
        kv_surrogate_ceiling: None,
    });
    cloned_right.clone_status = CloneStatus::Shadowed;
    state
        .credentials
        .catalog()
        .put_collection(db_id, &cloned_right)
        .expect("put cloned_right");

    let plan = PhysicalPlan::Query(QueryOp::HashJoin {
        left_collection: QualifiedCollection::new(db_id, "orders"),
        right_collection: QualifiedCollection::new(db_id, "users_clone"),
        left_alias: None,
        right_alias: None,
        on: vec![("user_id".into(), "id".into())],
        join_type: "inner".into(),
        limit: 0,
        projection: Vec::new(),
        computed_projection: Vec::new(),
        join_filters: Vec::new(),
        post_filters: Vec::new(),
        left_input: None,
        right_input: None,
        left_bitmap: None,
        right_bitmap: None,
        left_rls_filters: Vec::new(),
        right_rls_filters: Vec::new(),
        left_scan_filters: Vec::new(),
        right_scan_filters: Vec::new(),
        left_rows: Default::default(),
        right_rows: Default::default(),
    });
    let task = PhysicalTask {
        tenant_id,
        vshard_id: crate::types::VShardId::new(0),
        database_id: db_id,
        plan,
        post_set_op: PostSetOp::None,
        txn_id: None,
    };

    assert!(
        reads_live_clone(&state, &task).expect("reads_live_clone"),
        "join with live clone on the right side must be flagged"
    );
    let err = resolve_read(
        &state,
        task,
        tenant_id,
        &CloneReadParams {
            as_of_ordinal: None,
        },
    )
    .await
    .err()
    .expect("join reading right-side live clone must refuse instead of passthrough");
    assert!(matches!(err, crate::Error::PlanError { .. }), "{err:?}");
}
