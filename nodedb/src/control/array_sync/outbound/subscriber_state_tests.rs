use super::*;

fn make_store() -> Arc<SubscriberStore> {
    SubscriberStore::in_memory().expect("in-memory store should open")
}

#[test]
fn register_fresh_starts_at_zero() {
    let store = make_store();
    let map = SubscriberMap::new(Arc::clone(&store));
    let state = map.register("s1", "arr", None);
    assert_eq!(state.last_pushed_hlc, Hlc::ZERO);
    assert_eq!(state.session_id, "s1");
    assert_eq!(state.array_name, "arr");
}

#[test]
fn mark_sent_advances_cursor() {
    use nodedb_array::sync::replica_id::ReplicaId;
    let store = make_store();
    let map = SubscriberMap::new(Arc::clone(&store));
    map.register("s1", "arr", None);

    let hlc1 = Hlc::new(100, 0, ReplicaId::new(1)).unwrap();
    map.mark_sent("s1", "arr", hlc1);

    let state = map.get("s1", "arr").expect("state should exist");
    assert_eq!(state.last_pushed_hlc, hlc1);
}

#[test]
fn mark_sent_does_not_go_backwards() {
    use nodedb_array::sync::replica_id::ReplicaId;
    let store = make_store();
    let map = SubscriberMap::new(Arc::clone(&store));
    map.register("s1", "arr", None);

    let hlc2 = Hlc::new(200, 0, ReplicaId::new(1)).unwrap();
    let hlc1 = Hlc::new(100, 0, ReplicaId::new(1)).unwrap();
    map.mark_sent("s1", "arr", hlc2);
    map.mark_sent("s1", "arr", hlc1); // should be ignored

    let state = map.get("s1", "arr").expect("state should exist");
    assert_eq!(state.last_pushed_hlc, hlc2);
}

#[test]
fn remove_session_clears_all_arrays() {
    let store = make_store();
    let map = SubscriberMap::new(Arc::clone(&store));
    map.register("s1", "arr1", None);
    map.register("s1", "arr2", None);
    map.register("s2", "arr1", None);
    map.remove_session("s1");
    assert!(map.get("s1", "arr1").is_none());
    assert!(map.get("s1", "arr2").is_none());
    assert!(map.get("s2", "arr1").is_some());
}

#[test]
fn same_name_in_different_databases_has_independent_cursor_and_persistence() {
    use nodedb_array::sync::replica_id::ReplicaId;
    let store = make_store();
    let map = SubscriberMap::new(Arc::clone(&store));
    let db1 = DatabaseId::new(1);
    let db2 = DatabaseId::new(2);
    let h1 = Hlc::new(10, 0, ReplicaId::new(1)).unwrap();
    let h2 = Hlc::new(20, 0, ReplicaId::new(1)).unwrap();
    map.register_in_database("s1", db1, 0, "same", None);
    map.register_in_database("s1", db2, 0, "same", None);
    map.mark_sent_in_database("s1", db1, 0, "same", h1);
    map.mark_sent_in_database("s1", db2, 0, "same", h2);
    assert_eq!(
        map.get_in_database("s1", db1, 0, "same")
            .unwrap()
            .last_pushed_hlc,
        h1
    );
    assert_eq!(
        map.get_in_database("s1", db2, 0, "same")
            .unwrap()
            .last_pushed_hlc,
        h2
    );

    let reloaded = SubscriberMap::new(store);
    assert_eq!(
        reloaded
            .register_in_database("s1", db1, 0, "same", None)
            .last_pushed_hlc,
        h1
    );
    assert_eq!(
        reloaded
            .register_in_database("s1", db2, 0, "same", None)
            .last_pushed_hlc,
        h2
    );
}

#[test]
fn same_database_and_array_are_isolated_by_tenant() {
    use nodedb_array::sync::replica_id::ReplicaId;
    let store = make_store();
    let map = SubscriberMap::new(Arc::clone(&store));
    let database_id = DatabaseId::new(7);
    let tenant_one_hlc = Hlc::new(10, 0, ReplicaId::new(1)).unwrap();
    let tenant_two_hlc = Hlc::new(20, 0, ReplicaId::new(1)).unwrap();

    map.register_in_database("s1", database_id, 1, "same", None);
    map.register_in_database("s1", database_id, 2, "same", None);
    map.mark_sent_in_database("s1", database_id, 1, "same", tenant_one_hlc);
    map.mark_sent_in_database("s1", database_id, 2, "same", tenant_two_hlc);

    assert_eq!(
        map.get_in_database("s1", database_id, 1, "same")
            .unwrap()
            .last_pushed_hlc,
        tenant_one_hlc
    );
    assert_eq!(
        map.get_in_database("s1", database_id, 2, "same")
            .unwrap()
            .last_pushed_hlc,
        tenant_two_hlc
    );

    let reloaded = SubscriberMap::new(store);
    assert_eq!(
        reloaded
            .register_in_database("s1", database_id, 1, "same", None)
            .last_pushed_hlc,
        tenant_one_hlc
    );
    assert_eq!(
        reloaded
            .register_in_database("s1", database_id, 2, "same", None)
            .last_pushed_hlc,
        tenant_two_hlc
    );
}

#[test]
fn cursor_persists_across_store_loads() {
    use nodedb_array::sync::replica_id::ReplicaId;
    let store = make_store();
    let map = SubscriberMap::new(Arc::clone(&store));
    map.register("s1", "arr", None);
    let hlc = Hlc::new(42, 0, ReplicaId::new(1)).unwrap();
    map.mark_sent("s1", "arr", hlc);

    // Simulate a new in-memory map reading from the same store.
    let map2 = SubscriberMap::new(Arc::clone(&store));
    let loaded = map2.register("s1", "arr", None);
    assert_eq!(loaded.last_pushed_hlc, hlc);
}
