use super::*;
use crate::engine::graph::edge_store::temporal::{TOMBSTONE_SENTINEL, versioned_edge_key};
use nodedb_types::OrdinalClock;

const T: TenantId = TenantId::new(1);
const DB: DatabaseId = DatabaseId::DEFAULT;
const D: u64 = 0;
const COLL: &str = "people";

fn make_store() -> (EdgeStore, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let store = EdgeStore::open(&dir.path().join("graph.redb")).unwrap();
    (store, dir)
}

fn e<'a>(src: &'a str, label: &'a str, dst: &'a str) -> EdgeRef<'a> {
    EdgeRef::new(DB, T, COLL, src, label, dst)
}

fn put(store: &EdgeStore, clock: &OrdinalClock, src: &str, label: &str, dst: &str, p: &[u8]) {
    let ord = clock.next_ordinal();
    store
        .put_edge_versioned(e(src, label, dst), p, ord, ord, i64::MAX)
        .unwrap();
}

fn soft_delete(store: &EdgeStore, clock: &OrdinalClock, src: &str, label: &str, dst: &str) {
    let ord = clock.next_ordinal();
    store.soft_delete_edge(e(src, label, dst), ord).unwrap();
}

#[test]
fn put_and_get_edge_current_state() {
    let (store, _dir) = make_store();
    let clock = OrdinalClock::new();
    put(&store, &clock, "alice", "KNOWS", "bob", b"props");

    let result = store.get_edge(D, T, COLL, "alice", "KNOWS", "bob").unwrap();
    assert_eq!(result, Some(b"props".to_vec()));
}

#[test]
fn get_nonexistent_edge_returns_none() {
    let (store, _dir) = make_store();
    let result = store.get_edge(D, T, COLL, "alice", "KNOWS", "bob").unwrap();
    assert!(result.is_none());
}

#[test]
fn soft_deleted_edge_is_invisible_to_current_state() {
    let (store, _dir) = make_store();
    let clock = OrdinalClock::new();
    put(&store, &clock, "alice", "KNOWS", "bob", b"v1");
    soft_delete(&store, &clock, "alice", "KNOWS", "bob");
    assert!(
        store
            .get_edge(D, T, COLL, "alice", "KNOWS", "bob")
            .unwrap()
            .is_none()
    );
}

#[test]
fn put_after_soft_delete_resurrects_edge() {
    let (store, _dir) = make_store();
    let clock = OrdinalClock::new();
    put(&store, &clock, "alice", "KNOWS", "bob", b"v1");
    soft_delete(&store, &clock, "alice", "KNOWS", "bob");
    put(&store, &clock, "alice", "KNOWS", "bob", b"v2");
    assert_eq!(
        store.get_edge(D, T, COLL, "alice", "KNOWS", "bob").unwrap(),
        Some(b"v2".to_vec())
    );
}

#[test]
fn scan_with_prefix_yields_current_state_only() {
    let (store, _dir) = make_store();
    let clock = OrdinalClock::new();
    put(&store, &clock, "a", "L", "b", b"v1");
    put(&store, &clock, "a", "L", "b", b"v2");
    put(&store, &clock, "a", "L", "c", b"x");
    soft_delete(&store, &clock, "a", "L", "c");

    let edges = store
        .scan_edges_with_prefix(D, T, &format!("{COLL}\x00a\x00L\x00"), |c, s, l, d, eid| {
            Edge {
                collection: c.to_string(),
                src_id: s.to_string(),
                label: l.to_string(),
                dst_id: d.to_string(),
                edge_id: eid.to_string(),
                properties: Vec::new(),
            }
        })
        .unwrap();
    assert_eq!(edges.len(), 1);
    assert_eq!(edges[0].dst_id, "b");
    assert_eq!(edges[0].properties, b"v2");
}

#[test]
fn scan_all_edges_decoded_current_state() {
    let (store, _dir) = make_store();
    let clock = OrdinalClock::new();
    put(&store, &clock, "a", "L", "b", b"v1");
    put(&store, &clock, "a", "L", "b", b"v2");
    put(&store, &clock, "c", "L", "d", b"live");
    soft_delete(&store, &clock, "c", "L", "d");

    let out = store.scan_all_edges_decoded(None).unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].7, b"v2".to_vec());
}

#[test]
fn scan_all_edges_decoded_as_of_earlier_ordinal() {
    let (store, _dir) = make_store();
    store
        .put_edge_versioned(e("a", "L", "b"), b"v1", 100, 100, i64::MAX)
        .unwrap();
    store
        .put_edge_versioned(e("a", "L", "b"), b"v2", 200, 200, i64::MAX)
        .unwrap();
    store.soft_delete_edge(e("a", "L", "b"), 300).unwrap();

    let at_150 = store.scan_all_edges_decoded(Some(150)).unwrap();
    assert_eq!(at_150.len(), 1);
    assert_eq!(at_150[0].7, b"v1".to_vec());

    let at_250 = store.scan_all_edges_decoded(Some(250)).unwrap();
    assert_eq!(at_250[0].7, b"v2".to_vec());

    let at_350 = store.scan_all_edges_decoded(Some(350)).unwrap();
    assert!(
        at_350.is_empty(),
        "tombstoned at 300 — must be empty at 350"
    );
}

#[test]
fn tenants_are_isolated() {
    let (store, _dir) = make_store();
    let t1 = TenantId::new(1);
    let t2 = TenantId::new(2);
    store
        .put_edge_versioned(
            EdgeRef::new(DB, t1, COLL, "a", "L", "b"),
            b"t1",
            10,
            10,
            i64::MAX,
        )
        .unwrap();
    store
        .put_edge_versioned(
            EdgeRef::new(DB, t2, COLL, "a", "L", "b"),
            b"t2",
            20,
            20,
            i64::MAX,
        )
        .unwrap();
    assert_eq!(
        store.get_edge(D, t1, COLL, "a", "L", "b").unwrap(),
        Some(b"t1".to_vec())
    );
    assert_eq!(
        store.get_edge(D, t2, COLL, "a", "L", "b").unwrap(),
        Some(b"t2".to_vec())
    );
}

#[test]
fn put_edge_raw_preserves_versioned_key_and_mirrors_reverse() {
    let (store, _dir) = make_store();
    let key = versioned_edge_key(COLL, "a", "L", "b", 123).unwrap();
    let payload = EdgeValuePayload::new(0, i64::MAX, b"hello".to_vec())
        .encode()
        .unwrap();
    store.put_edge_raw(D, T, &key, &payload).unwrap();
    assert_eq!(
        store.get_edge(D, T, COLL, "a", "L", "b").unwrap(),
        Some(b"hello".to_vec())
    );

    let tkey = versioned_edge_key(COLL, "a", "L", "b", 200).unwrap();
    store.put_edge_raw(D, T, &tkey, TOMBSTONE_SENTINEL).unwrap();
    assert!(store.get_edge(D, T, COLL, "a", "L", "b").unwrap().is_none());
}

#[test]
fn put_edge_raw_rejects_unversioned_key() {
    let (store, _dir) = make_store();
    let err = store
        .put_edge_raw(D, T, "c\x00a\x00L\x00b", b"x")
        .unwrap_err();
    match err {
        crate::Error::BadRequest { detail } => {
            assert!(detail.contains("malformed versioned key"));
        }
        other => panic!("unexpected error: {other:?}"),
    }
}
