use super::*;

#[test]
fn define_and_get() {
    let store = ScopeStore::new();
    store
        .define(
            "profile:read",
            vec![
                ("read".into(), "user_profiles".into()),
                ("read".into(), "user_settings".into()),
            ],
            vec![],
            "admin",
        )
        .unwrap();

    let scope = store.get("profile:read").unwrap();
    assert_eq!(scope.grants.len(), 2);
}

#[test]
fn scope_composition() {
    let store = ScopeStore::new();
    store
        .define(
            "profile:read",
            vec![("read".into(), "profiles".into())],
            vec![],
            "admin",
        )
        .unwrap();
    store
        .define(
            "orders:write",
            vec![("write".into(), "orders".into())],
            vec![],
            "admin",
        )
        .unwrap();
    store
        .define(
            "customer",
            vec![],
            vec!["profile:read".into(), "orders:write".into()],
            "admin",
        )
        .unwrap();

    let resolved = store.resolve("customer");
    assert_eq!(resolved.len(), 2);
    assert!(resolved.contains(&("read".into(), "profiles".into())));
    assert!(resolved.contains(&("write".into(), "orders".into())));
}

#[test]
fn cycle_detection() {
    let store = ScopeStore::new();
    // Create a → b → a cycle (manually bypass validation for test).
    {
        let mut scopes = store.scopes.write().unwrap();
        scopes.insert(
            "a".into(),
            ScopeDefinition {
                name: "a".into(),
                grants: vec![("read".into(), "t1".into())],
                includes: vec!["b".into()],
                created_by: "test".into(),
                created_at: 0,
            },
        );
        scopes.insert(
            "b".into(),
            ScopeDefinition {
                name: "b".into(),
                grants: vec![("write".into(), "t2".into())],
                includes: vec!["a".into()],
                created_by: "test".into(),
                created_at: 0,
            },
        );
    }
    // Should not infinite loop.
    let resolved = store.resolve("a");
    assert_eq!(resolved.len(), 2);
}

#[test]
fn scope_grants_check() {
    let store = ScopeStore::new();
    store
        .define(
            "profile:read",
            vec![("read".into(), "profiles".into())],
            vec![],
            "admin",
        )
        .unwrap();

    assert!(store.scope_grants("profile:read", "read", "profiles"));
    assert!(!store.scope_grants("profile:read", "write", "profiles"));
}

#[test]
fn include_validation() {
    let store = ScopeStore::new();
    let result = store.define("bad", vec![], vec!["nonexistent".into()], "admin");
    assert!(result.is_err());
}

#[test]
fn scopes_persist_and_reload_across_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("catalog.redb");

    {
        let catalog = SystemCatalog::open(&path).expect("open catalog");
        let store = ScopeStore::open(catalog).expect("open scope store");
        store
            .define(
                "profile:read",
                vec![("read".into(), "profiles".into())],
                vec![],
                "admin",
            )
            .expect("define base scope");
        store
            .define(
                "reader",
                vec![("read".into(), "settings".into())],
                vec!["profile:read".into()],
                "admin",
            )
            .expect("define composite scope");
        store
            .define(
                "temp:drop",
                vec![("write".into(), "logs".into())],
                vec![],
                "admin",
            )
            .expect("define temp scope");
        assert!(
            store
                .alter(
                    "profile:read",
                    Some(vec![("read".into(), "user_profiles".into())]),
                    None,
                )
                .expect("alter scope")
        );
        assert!(store.drop_scope("temp:drop").expect("drop scope"));
    }

    let catalog = SystemCatalog::open(&path).expect("reopen catalog");
    let reloaded = ScopeStore::open(catalog).expect("reopen scope store");
    assert!(reloaded.get("temp:drop").is_none());
    assert!(reloaded.scope_grants("reader", "read", "user_profiles"));
    assert!(reloaded.scope_grants("reader", "read", "settings"));
}
