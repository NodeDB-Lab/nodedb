use std::sync::Arc;

use crate::control::cluster::test_one_node::boot;
use crate::control::security::identity::{AuthenticatedIdentity, DatabaseSet, Role};
use crate::types::TenantId;

use super::*;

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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_create_tenant_same_name_serializes_without_wasting_ids() {
    let cluster = boot().await;
    let state = Arc::clone(&cluster.state);
    let id_a = superuser();
    let id_b = superuser();
    let state_a = Arc::clone(&state);
    let state_b = Arc::clone(&state);

    let (res_a, res_b) = tokio::join!(
        create_tenant(&state_a, &id_a, &["CREATE", "TENANT", "acme"]),
        create_tenant(&state_b, &id_b, &["CREATE", "TENANT", "acme"]),
    );

    let ok_count = usize::from(res_a.is_ok()) + usize::from(res_b.is_ok());
    assert_eq!(
        ok_count, 1,
        "exactly one caller wins: {res_a:?} / {res_b:?}"
    );
    let err = res_a.err().or_else(|| res_b.err()).expect("loser error");
    assert_eq!(err.sqlstate, "42710");

    let catalog = state.credentials.catalog();
    let acme = catalog
        .find_tenant_by_name("acme")
        .expect("read tenant")
        .expect("acme created");
    // No leaked tenant ID from the losing request.
    assert_eq!(
        acme.tenant_id,
        crate::control::security::catalog::tenant_id_hwm::FIRST_USER_TENANT_ID
    );
    assert_eq!(
        catalog
            .allocate_tenant_id()
            .expect("next tenant id allocation"),
        acme.tenant_id + 1
    );

    cluster.shutdown().await;
}
