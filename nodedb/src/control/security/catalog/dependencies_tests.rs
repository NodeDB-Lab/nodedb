use super::*;

fn make_catalog() -> SystemCatalog {
    let dir = tempfile::tempdir().unwrap();
    SystemCatalog::open(&dir.path().join("system.redb")).unwrap()
}

fn collection_dependency(name: &str) -> Dependency {
    Dependency {
        target_type: "collection".into(),
        target_name: name.into(),
    }
}

#[test]
fn store_and_find_dependents() {
    let catalog = make_catalog();
    catalog
        .put_dependencies(
            DatabaseId::DEFAULT,
            "function",
            1,
            "f",
            &[collection_dependency("users")],
        )
        .unwrap();

    let deps = catalog
        .find_dependents(DatabaseId::DEFAULT, 1, "collection", "users")
        .unwrap();
    assert_eq!(deps, vec![("function".into(), "f".into())]);
}

#[test]
fn no_dependents() {
    let catalog = make_catalog();
    let deps = catalog
        .find_dependents(DatabaseId::DEFAULT, 1, "collection", "orders")
        .unwrap();
    assert!(deps.is_empty());
}

#[test]
fn tenant_isolation() {
    let catalog = make_catalog();
    catalog
        .put_dependencies(
            DatabaseId::DEFAULT,
            "function",
            1,
            "f",
            &[collection_dependency("users")],
        )
        .unwrap();

    let deps = catalog
        .find_dependents(DatabaseId::DEFAULT, 2, "collection", "users")
        .unwrap();
    assert!(deps.is_empty());
}

#[test]
fn same_tenant_and_name_are_isolated_by_database() {
    let catalog = make_catalog();
    let db1 = DatabaseId::new(1);
    let db2 = DatabaseId::new(2);
    catalog
        .put_dependencies(db1, "function", 1, "f", &[collection_dependency("users")])
        .unwrap();
    catalog
        .put_dependencies(db2, "function", 1, "f", &[collection_dependency("orders")])
        .unwrap();

    assert_eq!(
        catalog
            .find_dependents(db1, 1, "collection", "users")
            .unwrap(),
        vec![("function".into(), "f".into())]
    );
    assert!(
        catalog
            .find_dependents(db1, 1, "collection", "orders")
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        catalog
            .find_dependents(db2, 1, "collection", "orders")
            .unwrap(),
        vec![("function".into(), "f".into())]
    );
}

#[test]
fn delete_dependencies_is_scoped_to_database() {
    let catalog = make_catalog();
    let db1 = DatabaseId::new(1);
    let db2 = DatabaseId::new(2);
    for database_id in [db1, db2] {
        catalog
            .put_dependencies(
                database_id,
                "function",
                1,
                "f",
                &[collection_dependency("users")],
            )
            .unwrap();
    }

    catalog
        .delete_dependencies(db1, "function", 1, "f")
        .unwrap();

    assert!(
        catalog
            .find_dependents(db1, 1, "collection", "users")
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        catalog
            .find_dependents(db2, 1, "collection", "users")
            .unwrap(),
        vec![("function".into(), "f".into())]
    );
}

#[test]
fn a_replacing_write_supersedes_the_previous_dependency_list() {
    let catalog = make_catalog();
    catalog
        .put_dependencies(
            DatabaseId::DEFAULT,
            "function",
            1,
            "f",
            &[collection_dependency("first")],
        )
        .unwrap();
    catalog
        .put_dependencies(
            DatabaseId::DEFAULT,
            "function",
            1,
            "f",
            &[collection_dependency("second")],
        )
        .unwrap();

    assert!(
        catalog
            .find_dependents(DatabaseId::DEFAULT, 1, "collection", "first")
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        catalog
            .find_dependents(DatabaseId::DEFAULT, 1, "collection", "second")
            .unwrap(),
        vec![("function".into(), "f".into())]
    );
}
