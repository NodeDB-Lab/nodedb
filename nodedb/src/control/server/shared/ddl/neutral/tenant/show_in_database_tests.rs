use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::catalog::StoredTenant;
use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
use crate::wal::WalManager;

fn test_state() -> (tempfile::TempDir, Arc<SharedState>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("show-quota.wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 16);
    let state = SharedState::new(dispatcher, wal).expect("state");
    let catalog = state.credentials.catalog();
    catalog
        .bootstrap_default_database()
        .expect("bootstrap default");
    for (id, name, admin) in [(1, "alpha", "ta_alpha"), (2, "beta", "ta_beta")] {
        catalog
            .put_tenant(&StoredTenant {
                tenant_id: id,
                name: name.into(),
                created_at: 0,
                is_active: true,
                admin_username: admin.into(),
            })
            .expect("put tenant");
    }
    (dir, state)
}

#[test]
fn tenant_admin_cannot_show_foreign_tenant_quota_or_usage() {
    let (_dir, state) = test_state();
    let ta_alpha = AuthenticatedIdentity::new_regular(
        10,
        "ta_alpha",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::TenantAdmin],
        None,
        DatabaseSet::All,
    );
    let ca = AuthenticatedIdentity::new_regular(
        11,
        "ca",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::ClusterAdmin],
        None,
        DatabaseSet::All,
    );

    let q_err = handle_show_tenant_quota_in_database(&state, &ta_alpha, "beta", "default")
        .expect_err("tenant_admin cannot view foreign tenant quota");
    assert_eq!(q_err.sqlstate, "42501");
    let u_err = handle_show_tenant_usage_in_database(&state, &ta_alpha, "beta", "default")
        .expect_err("tenant_admin cannot view foreign tenant usage");
    assert_eq!(u_err.sqlstate, "42501");

    assert!(handle_show_tenant_quota_in_database(&state, &ta_alpha, "alpha", "default").is_ok());
    assert!(handle_show_tenant_quota_in_database(&state, &ca, "beta", "default").is_ok());
    assert!(handle_show_tenant_usage_in_database(&state, &ca, "beta", "default").is_ok());
}
