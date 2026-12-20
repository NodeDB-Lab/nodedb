use std::sync::Arc;

use super::*;
use crate::control::cluster::test_one_node::boot;
use crate::control::security::identity::{DatabaseSet, Role};
use crate::types::TenantId;

fn role(name: &str, parent: Option<&str>) -> (String, CustomRole) {
    (
        name.to_string(),
        CustomRole {
            name: name.to_string(),
            tenant_id: TenantId::new(1),
            parent: parent.map(str::to_string),
            created_at: 0,
        },
    )
}

#[test]
fn a_new_parent_keeps_the_role_creation_time() {
    let visible: HashMap<_, _> = [role("a", None), role("b", None)].into();
    let stored = plan_role_parent(&visible, "a", Some("b"), 777).expect("plan");
    assert_eq!(stored.created_at, 777);
    assert_eq!(stored.parent, "b");
    assert_eq!(stored.tenant_id, 1);
}

#[test]
fn clearing_the_parent_keeps_the_role_creation_time() {
    let visible: HashMap<_, _> = [role("a", Some("b")), role("b", None)].into();
    let stored = plan_role_parent(&visible, "a", None, 555).expect("plan");
    assert_eq!(stored.created_at, 555);
    assert_eq!(stored.parent, "");
}

#[test]
fn a_parent_that_already_inherits_the_role_is_a_cycle() {
    let visible: HashMap<_, _> = [role("a", Some("b")), role("b", None)].into();
    let refused = plan_role_parent(&visible, "b", Some("a"), 1).expect_err("cycle");
    assert_eq!(refused.sqlstate, "42P16");
}

#[test]
fn a_missing_role_or_parent_is_refused() {
    let visible: HashMap<_, _> = [role("a", None)].into();
    let no_role = plan_role_parent(&visible, "gone", Some("a"), 1).expect_err("role");
    assert_eq!(no_role.sqlstate, "42704");
    let no_parent = plan_role_parent(&visible, "a", Some("gone"), 1).expect_err("parent");
    assert_eq!(no_parent.sqlstate, "42704");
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_create_role_same_name_serializes_cleanly() {
    let cluster = boot().await;
    let state = Arc::clone(&cluster.state);
    let s_a = Arc::clone(&state);
    let s_b = Arc::clone(&state);
    let id_a = superuser();
    let id_b = superuser();

    let (res_a, res_b) = tokio::join!(
        create_role(&s_a, &id_a, &["CREATE", "ROLE", "auditor"]),
        create_role(&s_b, &id_b, &["CREATE", "ROLE", "auditor"]),
    );

    let ok_count = usize::from(res_a.is_ok()) + usize::from(res_b.is_ok());
    assert_eq!(ok_count, 1, "exactly one wins: {res_a:?} / {res_b:?}");
    let err = res_a.err().or_else(|| res_b.err()).expect("loser error");
    assert_eq!(err.sqlstate, "42710");
    assert!(state.roles.get_role("auditor").is_some());
    cluster.shutdown().await;
}
