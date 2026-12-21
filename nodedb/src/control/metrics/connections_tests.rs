use super::*;
use crate::control::server::shared::session::{ConnectionId, ConnectionMetadata};

fn addr(port: u16) -> std::net::SocketAddr {
    std::net::SocketAddr::from(([127, 0, 0, 1], port))
}

#[test]
fn native_guard_drop_decrements_and_removes_entry() {
    let tracker = Arc::new(ConnectionTracker::new());
    let db = DatabaseId::new(5);
    let first = tracker.track_native(db);
    let second = tracker.track_native(db);
    assert_eq!(tracker.connections_by_database().get(&db), Some(&2));
    drop(first);
    assert_eq!(tracker.connections_by_database().get(&db), Some(&1));
    drop(second);
    assert!(tracker.connections_by_database().is_empty());
}

#[test]
fn native_guard_drop_on_panic_unwind_decrements() {
    let tracker = Arc::new(ConnectionTracker::new());
    let db = DatabaseId::new(6);
    let t = Arc::clone(&tracker);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _guard = t.track_native(db);
        panic!("exit path");
    }));
    assert!(result.is_err());
    assert!(tracker.connections_by_database().is_empty());
}

#[test]
fn sums_pgwire_and_native() {
    let tracker = Arc::new(ConnectionTracker::new());
    let store = Arc::new(SessionStore::new());
    let metadata = ConnectionMetadata {
        peer_addr: addr(4000),
        local_addr: addr(5432),
    };
    let id = ConnectionId::new(1).unwrap();
    store.register_connection(id, metadata).unwrap();
    store.set_current_database(id, DatabaseId::new(3));
    tracker.register_pgwire(&store);
    let _native = tracker.track_native(DatabaseId::new(3));
    let _other = tracker.track_native(DatabaseId::new(4));

    let totals = tracker.connections_by_database();
    assert_eq!(totals.get(&DatabaseId::new(3)), Some(&2));
    assert_eq!(totals.get(&DatabaseId::new(4)), Some(&1));

    drop(store);
    let totals = tracker.connections_by_database();
    assert_eq!(totals.get(&DatabaseId::new(3)), Some(&1));
}
