use super::*;

fn make_catalog() -> (tempfile::TempDir, SystemCatalog) {
    let dir = tempfile::tempdir().unwrap();
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    (dir, catalog)
}

fn view(database_id: u64, name: &str, source: &str) -> StoredMaterializedView {
    StoredMaterializedView {
        database_id,
        tenant_id: 1,
        name: name.into(),
        source: source.into(),
        query_sql: format!("SELECT * FROM {source}"),
        refresh_mode: "auto".into(),
        owner: "alice".into(),
        created_at: 0,
        descriptor_version: 0,
        modification_hlc: Default::default(),
    }
}

/// Two databases of one tenant hold a same-named view. A delete in one
/// leaves the other's row standing.
#[test]
fn views_of_one_database_survive_a_delete_in_another() {
    let (_dir, cat) = make_catalog();
    cat.put_materialized_view(&view(2, "mv_orders", "orders"))
        .unwrap();
    cat.put_materialized_view(&view(3, "mv_orders", "sales"))
        .unwrap();

    cat.delete_materialized_view(3, 1, "mv_orders").unwrap();

    let kept = cat
        .get_committed_materialized_view(2, 1, "mv_orders")
        .unwrap()
        .expect("the key is scoped by database");
    assert_eq!(kept.source, "orders");
    assert!(
        cat.get_committed_materialized_view(3, 1, "mv_orders")
            .unwrap()
            .is_none()
    );
}

#[test]
fn listing_a_tenant_excludes_another_database() {
    let (_dir, cat) = make_catalog();
    cat.put_materialized_view(&view(2, "mv_a", "orders"))
        .unwrap();
    cat.put_materialized_view(&view(2, "mv_b", "orders"))
        .unwrap();
    cat.put_materialized_view(&view(3, "mv_c", "orders"))
        .unwrap();

    assert_eq!(cat.list_materialized_views(2, 1).unwrap().len(), 2);
    assert_eq!(cat.list_materialized_views(3, 1).unwrap().len(), 1);
    assert_eq!(cat.load_all_materialized_views().unwrap().len(), 3);
}

#[test]
fn listing_a_database_excludes_a_tenant_sharing_an_id_prefix() {
    let (_dir, cat) = make_catalog();
    let mut other_tenant = view(2, "mv_a", "orders");
    other_tenant.tenant_id = 11;
    cat.put_materialized_view(&view(2, "mv_a", "orders"))
        .unwrap();
    cat.put_materialized_view(&other_tenant).unwrap();

    assert_eq!(cat.list_materialized_views(2, 1).unwrap().len(), 1);
    assert_eq!(cat.list_materialized_views_in_database(2).unwrap().len(), 2);
}
