use super::*;

const TARGET: DatabaseTarget = DatabaseTarget {
    source: DatabaseId::new(1025),
    dest: DatabaseId::new(2048),
    restore_id: 0,
    restore_cut: i64::MAX,
    event_source: EventSource::Restore,
};

#[test]
fn a_source_name_moves_to_the_destination_database() {
    let name = TARGET
        .resolve("1025/orders")
        .expect("qualified for the source");
    assert_eq!(name.bare, "orders");
    assert_eq!(name.stored.as_str(), "2048/orders");
    assert_eq!(
        name.key(TARGET.dest),
        CollectionKey::from_bare(DatabaseId::new(2048), "orders")
    );
}

#[test]
fn a_name_qualified_for_another_database_is_refused() {
    assert!(TARGET.resolve("7/orders").is_err());
    assert!(TARGET.resolve("orders").is_err());
}

#[test]
fn the_default_database_keeps_bare_names() {
    let target = DatabaseTarget {
        source: DatabaseId::DEFAULT,
        dest: DatabaseId::DEFAULT,
        restore_id: 0,
        restore_cut: i64::MAX,
        event_source: EventSource::Restore,
    };
    let name = target
        .resolve("orders")
        .expect("bare in the default database");
    assert_eq!(name.stored.as_str(), "orders");
}

#[test]
fn a_scoped_key_must_name_the_source_database_and_tenant() {
    let name = TARGET
        .resolve_scoped("1025:7:1025/metrics", 7)
        .expect("scoped key of the source database");
    assert_eq!(name.stored.as_str(), "2048/metrics");
    assert!(TARGET.resolve_scoped("0:7:metrics", 7).is_err());
    assert!(TARGET.resolve_scoped("1025:8:1025/metrics", 7).is_err());
    assert!(TARGET.resolve_scoped("1025:7", 7).is_err());
}
