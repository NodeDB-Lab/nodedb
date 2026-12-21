use std::sync::{Arc, Mutex};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
use crate::event::action::{
    ActionContext, ActionId, ActionKey, ActionPayload, ActionRequeueInbox, FailedAction,
};
use crate::event::trigger::TriggerDlq;
use crate::types::TenantId;
use crate::wal::WalManager;
use nodedb_types::DatabaseId;

fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("create test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("construct shared state");
    (state, dir)
}

fn regular(tenant_id: u64, role: Role) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        100,
        "user",
        TenantId::new(tenant_id),
        AuthMethod::Trust,
        vec![role],
        None,
        DatabaseSet::All,
    )
}

fn superuser() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        1,
        "nodedb",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    )
}

fn failed_for_tenant(tenant_id: u64, row_id: &str) -> FailedAction {
    FailedAction {
        key: ActionKey {
            source_lsn: tenant_id,
            source_sequence: 1,
            source_vshard: 0,
            action: ActionId::TriggerRow {
                trigger_name: format!("trig_{tenant_id}"),
            },
        },
        payload: ActionPayload::TriggerRow {
            operation: "INSERT".into(),
            new_fields: None,
            old_fields: None,
        },
        context: ActionContext {
            database_id: DatabaseId::DEFAULT,
            tenant_id,
            collection: "orders".into(),
            row_id: row_id.into(),
            cascade_depth: 0,
        },
        attempts: 3,
        last_error: format!("secret_err_tenant_{tenant_id}"),
    }
}

#[test]
fn requeue_and_show_trigger_dlq_enforce_role_and_tenant_boundaries() {
    let (state, dir) = test_state();
    let rw1 = regular(1, Role::ReadWrite);
    let admin1 = regular(1, Role::TenantAdmin);
    let su = superuser();

    // Role check fires first (42501), before inspecting DLQ state.
    let rw_err = requeue_trigger_dlq(&state, &rw1, 1).expect_err("readwrite refused");
    assert_eq!(rw_err.sqlstate, "42501");

    let mut dlq = TriggerDlq::open(dir.path()).expect("open dlq");
    let id1 = dlq.enqueue(failed_for_tenant(1, "r1")).expect("enqueue t1");
    let id2 = dlq.enqueue(failed_for_tenant(2, "r2")).expect("enqueue t2");
    let _ = state.trigger_dlq.set(Arc::new(Mutex::new(dlq)));
    let _ = state
        .action_requeue
        .set(Arc::new(ActionRequeueInbox::for_cores(1)));

    // Still 42501 for regular user even when DLQ is running.
    assert_eq!(
        requeue_trigger_dlq(&state, &rw1, id1)
            .expect_err("rw refused")
            .sqlstate,
        "42501"
    );

    // Tenant admin sees only tenant 1's DLQ row, never tenant 2's error string.
    let shown = show_trigger_dlq(&state, &admin1, 100).expect("show dlq");
    let DdlResult::Rows(rows) = &shown[0] else {
        panic!("expected rows");
    };
    assert_eq!(rows.rows.len(), 1);
    assert_eq!(rows.rows[0]["tenant_id"].as_i64(), Some(1));

    // Cross-tenant requeue is hidden as 42704 without claiming id2.
    let cross = requeue_trigger_dlq(&state, &admin1, id2).expect_err("cross-tenant hidden");
    assert_eq!(cross.sqlstate, "42704");
    assert!(
        !state
            .trigger_dlq
            .get()
            .expect("dlq")
            .lock()
            .expect("lock")
            .is_claimed(id2),
        "refused cross-tenant requeue must leave id2 unclaimed"
    );

    // Same-tenant requeue by tenant_admin succeeds; superuser sees & requeues id2.
    requeue_trigger_dlq(&state, &admin1, id1).expect("admin1 requeues id1");
    // LIMIT 0 returns zero rows rather than one.
    let shown_zero = show_trigger_dlq(&state, &su, 0).expect("show dlq limit 0");
    let DdlResult::Rows(zero_rows) = &shown_zero[0] else {
        panic!("expected rows");
    };
    assert!(zero_rows.rows.is_empty());

    let shown_su = show_trigger_dlq(&state, &su, 100).expect("show su");
    let DdlResult::Rows(su_rows) = &shown_su[0] else {
        panic!("expected rows");
    };
    assert_eq!(su_rows.rows.len(), 1);
    assert_eq!(su_rows.rows[0]["tenant_id"].as_i64(), Some(2));
    requeue_trigger_dlq(&state, &su, id2).expect("su requeues id2");
}
