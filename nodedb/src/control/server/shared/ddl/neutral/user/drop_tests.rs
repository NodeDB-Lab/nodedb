// SPDX-License-Identifier: BUSL-1.1

use std::sync::Arc;

use super::*;
use crate::control::cluster::test_one_node::boot;
use crate::control::security::identity::{DatabaseSet, Role};
use crate::control::server::shared::ddl::neutral::user::create_user;
use crate::types::TenantId;

static TEST_PASSWORD: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| "p".repeat(20));

fn internal_superuser(id: u64, name: &str) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        id,
        name,
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_drop_of_last_two_superusers_always_keeps_one() {
    let cluster = boot().await;
    let state = Arc::clone(&cluster.state);
    let bootstrap = internal_superuser(0, "bootstrap_caller");

    // Ensure exactly two active superusers exist in the catalog.
    let catalog = state.credentials.catalog();
    for existing in catalog
        .load_all_users()
        .unwrap()
        .into_iter()
        .filter(is_stored_superuser)
    {
        catalog.delete_user(&existing.username).unwrap();
        state
            .credentials
            .install_replicated_drop(&existing.username);
    }

    create_user(
        &state,
        &bootstrap,
        "su_alpha",
        &TEST_PASSWORD,
        Some("superuser"),
        None,
        false,
    )
    .await
    .expect("create su_alpha");
    create_user(
        &state,
        &bootstrap,
        "su_beta",
        &TEST_PASSWORD,
        Some("superuser"),
        None,
        false,
    )
    .await
    .expect("create su_beta");

    let s_a = Arc::clone(&state);
    let s_b = Arc::clone(&state);
    let id_a = internal_superuser(99, "su_alpha");
    let id_b = internal_superuser(98, "su_beta");

    let (res_a, res_b) = tokio::join!(
        drop_user(&s_a, &id_a, &["DROP", "USER", "su_beta"]),
        drop_user(&s_b, &id_b, &["DROP", "USER", "su_alpha"]),
    );

    let ok_count = usize::from(res_a.is_ok()) + usize::from(res_b.is_ok());
    assert_eq!(
        ok_count, 1,
        "exactly one drop succeeds: {res_a:?} / {res_b:?}"
    );
    let err = res_a
        .err()
        .or_else(|| res_b.err())
        .expect("second drop refused");
    assert_eq!(err.sqlstate, "55006");

    let remaining_superusers: Vec<_> = catalog
        .load_all_users()
        .unwrap()
        .into_iter()
        .filter(|u| u.is_active && is_stored_superuser(u))
        .collect();
    assert_eq!(remaining_superusers.len(), 1);
    cluster.shutdown().await;
}
