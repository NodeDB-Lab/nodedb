use std::sync::Arc;

use nodedb_physical::physical_plan::DocumentOp;
use nodedb_physical::physical_task::PostSetOp;
use nodedb_types::id::VShardId;
use nodedb_types::{QualifiedCollection, RlsWriteCheck, SystemTimeScope};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::catalog::StoredCollection;
use crate::wal::WalManager;

fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("recon-gate.wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 4);
    let state = SharedState::new(dispatcher, wal).expect("state");
    (state, dir)
}

fn bulk_delete_task(db: DatabaseId, tenant: TenantId, name: &str) -> PhysicalTask {
    PhysicalTask {
        tenant_id: tenant,
        vshard_id: VShardId::new(0),
        database_id: db,
        plan: PhysicalPlan::Document(DocumentOp::BulkDelete {
            collection: QualifiedCollection::new(db, name),
            filters: Vec::new(),
            returning: None,
            ollp_predicted_surrogates: None,
            ollp_predicted_edges: None,
            rls_filters: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
            system_time: SystemTimeScope::Current,
            limit: None,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }
}

fn truncate_task(db: DatabaseId, tenant: TenantId, name: &str) -> PhysicalTask {
    PhysicalTask {
        tenant_id: tenant,
        vshard_id: VShardId::new(0),
        database_id: db,
        plan: PhysicalPlan::Document(DocumentOp::Truncate {
            collection: QualifiedCollection::new(db, name),
            restart_identity: false,
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }
}

#[test]
fn skips_non_edge_bearing_recon_task_and_matches_later_edge_bearing_task() {
    let (state, _dir) = test_state();
    let db = DatabaseId::new(1);
    let tenant = TenantId::new(1);

    let mut plain = StoredCollection::stamped_for_test(tenant.as_u64(), "plain", "alice");
    plain.database_id = db;
    plain.has_implicit_edges = false;
    state
        .credentials
        .catalog()
        .put_collection(db, &plain)
        .expect("put plain");

    let mut edges = StoredCollection::stamped_for_test(tenant.as_u64(), "edges", "alice");
    edges.database_id = db;
    edges.has_implicit_edges = true;
    state
        .credentials
        .catalog()
        .put_collection(db, &edges)
        .expect("put edges");

    let tasks = vec![
        bulk_delete_task(db, tenant, "plain"),
        bulk_delete_task(db, tenant, "edges"),
    ];
    assert_eq!(
        plan_needs_implicit_edge_recon(&state, &tasks, tenant).expect("gate check"),
        Some(("1/edges".to_string(), db))
    );

    let truncate_tasks = vec![
        bulk_delete_task(db, tenant, "plain"),
        truncate_task(db, tenant, "edges"),
    ];
    assert_eq!(
        plan_needs_implicit_edge_recon(&state, &truncate_tasks, tenant).expect("truncate check"),
        Some(("1/edges".to_string(), db))
    );
}

#[test]
fn a_mixed_batch_across_databases_names_the_edge_bearing_tasks_database() {
    let (state, _dir) = test_state();
    let first = DatabaseId::new(1);
    let second = DatabaseId::new(2);
    let tenant = TenantId::new(1);

    let mut plain = StoredCollection::stamped_for_test(tenant.as_u64(), "plain", "alice");
    plain.database_id = first;
    plain.has_implicit_edges = false;
    state
        .credentials
        .catalog()
        .put_collection(first, &plain)
        .expect("put plain");

    let mut edges = StoredCollection::stamped_for_test(tenant.as_u64(), "edges", "alice");
    edges.database_id = second;
    edges.has_implicit_edges = true;
    state
        .credentials
        .catalog()
        .put_collection(second, &edges)
        .expect("put edges");

    let tasks = vec![
        bulk_delete_task(first, tenant, "plain"),
        bulk_delete_task(second, tenant, "edges"),
    ];
    assert_eq!(
        plan_needs_implicit_edge_recon(&state, &tasks, tenant).expect("gate check"),
        Some(("2/edges".to_string(), second)),
        "the gate names the second database; dispatch must run under it, not under the first task's"
    );
}

#[test]
fn returns_none_when_no_recon_task_has_implicit_edges() {
    let (state, _dir) = test_state();
    let db = DatabaseId::new(1);
    let tenant = TenantId::new(1);

    let mut plain = StoredCollection::stamped_for_test(tenant.as_u64(), "plain", "alice");
    plain.database_id = db;
    plain.has_implicit_edges = false;
    state
        .credentials
        .catalog()
        .put_collection(db, &plain)
        .expect("put plain");

    let tasks = vec![
        bulk_delete_task(db, tenant, "plain"),
        bulk_delete_task(db, tenant, "plain"),
    ];
    assert_eq!(
        plan_needs_implicit_edge_recon(&state, &tasks, tenant).expect("gate check"),
        None
    );
}
