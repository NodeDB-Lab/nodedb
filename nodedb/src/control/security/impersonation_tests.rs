use super::*;

#[test]
fn impersonation_lifecycle() {
    let store = ImpersonationStore::new(3600);
    store
        .start_impersonation("admin_1", "alice_admin", "user_42", "bob")
        .unwrap();

    let imp = store.get_impersonation("admin_1").unwrap();
    assert_eq!(imp.target_username, "bob");
    assert_eq!(imp.admin_username, "alice_admin");

    // Can't impersonate twice.
    assert!(
        store
            .start_impersonation("admin_1", "alice_admin", "user_99", "carol")
            .is_err()
    );

    store.stop_impersonation("admin_1");
    assert!(store.get_impersonation("admin_1").is_none());
}

#[test]
fn delegation_refuses_an_expiry_past_the_clock_range() {
    let store = ImpersonationStore::new(3600);
    assert!(
        store
            .delegate("a", "b", vec!["s".into()], u64::MAX, "r")
            .is_err()
    );
    assert!(store.delegated_scopes("b").is_empty());
}

#[test]
fn delegation_lifecycle() {
    let store = ImpersonationStore::new(3600);
    store
        .delegate(
            "user_a",
            "user_b",
            vec!["profile:read".into()],
            3600,
            "vacation cover",
        )
        .unwrap();

    let scopes = store.delegated_scopes("user_b");
    assert_eq!(scopes, vec!["profile:read"]);

    store.revoke_delegation("user_a", "user_b");
    assert!(store.delegated_scopes("user_b").is_empty());
}

#[test]
fn delegation_list() {
    let store = ImpersonationStore::new(3600);
    store
        .delegate("a", "b", vec!["s1".into()], 3600, "r1")
        .unwrap();
    store
        .delegate("c", "d", vec!["s2".into()], 3600, "r2")
        .unwrap();

    assert_eq!(store.list_delegations().len(), 2);
}
