use super::*;

fn make_catalog() -> SystemCatalog {
    let dir = tempfile::tempdir().unwrap();
    SystemCatalog::open(&dir.path().join("system.redb")).unwrap()
}

fn sample_policy(tenant_id: u64, collection: &str, name: &str) -> RlsPolicy {
    RlsPolicy {
        name: name.into(),
        collection: collection.into(),
        display_collection: collection.into(),
        tenant_id,
        policy_type: PolicyType::Read,
        compiled_predicate: None,
        mode: PolicyMode::Permissive,
        on_deny: DenyMode::default(),
        enabled: true,
        created_by: "admin".into(),
        created_at: 1234,
    }
}

#[test]
fn put_get_delete_roundtrip() {
    let catalog = make_catalog();
    let runtime = sample_policy(1, "users", "p1");
    let stored = StoredRlsPolicy::from_runtime(&runtime, DatabaseId::DEFAULT, "").unwrap();
    catalog.put_rls_policy(&stored).unwrap();

    let loaded = catalog.get_rls_policy(1, "users", "p1").unwrap().unwrap();
    let runtime2 = loaded.to_runtime(&catalog).unwrap();
    assert_eq!(runtime2.name, "p1");
    assert_eq!(runtime2.collection, "users");
    assert!(matches!(runtime2.policy_type, PolicyType::Read));

    assert!(catalog.delete_rls_policy(1, "users", "p1").unwrap());
    assert!(catalog.get_rls_policy(1, "users", "p1").unwrap().is_none());
}

/// A row without a display name is malformed and does not compile.
#[test]
fn a_row_without_display_name_is_refused() {
    let catalog = make_catalog();
    let mut stored =
        StoredRlsPolicy::from_runtime(&sample_policy(1, "users", "p1"), DatabaseId::DEFAULT, "")
            .unwrap();
    stored.display_collection.clear();
    assert!(stored.to_runtime(&catalog).is_err());
    assert!(stored.collection_key().is_err());
}

#[test]
fn load_all_returns_every_tenant() {
    let catalog = make_catalog();
    for (tenant, name) in [(1, "a"), (1, "b"), (2, "c")] {
        let stored = StoredRlsPolicy::from_runtime(
            &sample_policy(tenant, "x", name),
            DatabaseId::DEFAULT,
            "",
        )
        .unwrap();
        catalog.put_rls_policy(&stored).unwrap();
    }
    let all = catalog.load_all_rls_policies().unwrap();
    assert_eq!(all.len(), 3);
}

/// A row whose collection is absent from the catalog cannot be typed;
/// `rehydrate` installs it as a restrictive deny-all under the same key
/// instead of dropping it or admitting every row.
#[test]
fn rehydrate_without_the_collection_installs_a_restrictive_deny_all() {
    let catalog = make_catalog();
    let mut runtime = sample_policy(1, "ghost", "p1");
    runtime.mode = PolicyMode::Permissive;
    let stored =
        StoredRlsPolicy::from_runtime(&runtime, DatabaseId::DEFAULT, "owner = $auth.id").unwrap();

    assert!(stored.to_runtime(&catalog).is_err());
    let installed = stored.rehydrate(&catalog);
    assert_eq!(installed.name, "p1");
    assert_eq!(installed.collection, "ghost");
    assert_eq!(installed.mode, PolicyMode::Restrictive);
    assert!(matches!(
        installed.compiled_predicate,
        Some(RlsPredicate::AlwaysFalse)
    ));
}
