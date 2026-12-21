use super::*;

fn make_catalog() -> SystemCatalog {
    let dir = tempfile::tempdir().unwrap();
    SystemCatalog::open(&dir.path().join("system.redb")).unwrap()
}

fn group(database_id: DatabaseId, stream: &str, name: &str) -> ConsumerGroupDef {
    ConsumerGroupDef {
        tenant_id: 1,
        name: name.into(),
        stream_name: stream.into(),
        owner: "admin".into(),
        created_at: 0,
        database_id,
        modification_hlc: nodedb_types::Hlc::ZERO,
    }
}

#[test]
fn groups_are_isolated_by_database() {
    let catalog = make_catalog();
    catalog
        .put_consumer_group(&group(DatabaseId::new(7), "orders", "analytics"))
        .unwrap();
    catalog
        .put_consumer_group(&group(DatabaseId::new(8), "orders", "analytics"))
        .unwrap();
    assert_eq!(catalog.load_all_consumer_groups().unwrap().len(), 2);
}

#[test]
fn concurrent_put_if_absent_has_one_winner() {
    use std::sync::{Arc, Barrier};

    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(SystemCatalog::open(&dir.path().join("system.redb")).unwrap());
    let barrier = Arc::new(Barrier::new(3));
    let first_catalog = Arc::clone(&catalog);
    let first_barrier = Arc::clone(&barrier);
    let first = std::thread::spawn(move || {
        first_barrier.wait();
        first_catalog.put_consumer_group_if_absent(&group(
            DatabaseId::new(7),
            "orders",
            "analytics",
        ))
    });
    let second_catalog = Arc::clone(&catalog);
    let second_barrier = Arc::clone(&barrier);
    let second = std::thread::spawn(move || {
        second_barrier.wait();
        second_catalog.put_consumer_group_if_absent(&group(
            DatabaseId::new(7),
            "orders",
            "analytics",
        ))
    });
    barrier.wait();
    assert_ne!(
        first.join().unwrap().unwrap(),
        second.join().unwrap().unwrap()
    );
    assert_eq!(catalog.load_all_consumer_groups().unwrap().len(), 1);
}

#[test]
fn put_if_absent_preserves_first_definition() {
    let catalog = make_catalog();
    let def = group(DatabaseId::new(7), "orders", "analytics");
    assert!(catalog.put_consumer_group_if_absent(&def).unwrap());
    assert!(!catalog.put_consumer_group_if_absent(&def).unwrap());
    let groups = catalog.load_all_consumer_groups().unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].name, def.name);
}
