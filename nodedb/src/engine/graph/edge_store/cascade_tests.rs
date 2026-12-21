use super::super::temporal::EdgeRef;
use super::*;
use nodedb_types::{DatabaseId, OrdinalClock};

const T: TenantId = TenantId::new(1);
const DB: DatabaseId = DatabaseId::DEFAULT;
const D: u64 = 0;
const COLL: &str = "people";

fn make_store() -> (EdgeStore, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let store = EdgeStore::open(&dir.path().join("graph.redb")).unwrap();
    (store, dir)
}

fn put_in(store: &EdgeStore, clock: &OrdinalClock, coll: &str, src: &str, dst: &str) -> i64 {
    let ord = clock.next_ordinal();
    store
        .put_edge_versioned(
            EdgeRef::new(DB, T, coll, src, "KNOWS", dst),
            b"p",
            ord,
            ord,
            i64::MAX,
        )
        .unwrap();
    ord
}

fn edge(src: &str, dst: &str) -> (String, String, String, String) {
    (
        src.to_string(),
        "KNOWS".to_string(),
        dst.to_string(),
        String::new(),
    )
}

/// A node's live edges are the edges of its own collection that name it
/// at either end. A tombstoned edge and another collection's edge are
/// not among them.
#[test]
fn a_nodes_live_edges_stay_in_its_collection() {
    let (store, _dir) = make_store();
    let clock = OrdinalClock::new();
    put_in(&store, &clock, COLL, "alice", "bob");
    put_in(&store, &clock, COLL, "dave", "alice");
    put_in(&store, &clock, COLL, "alice", "carol");
    put_in(&store, &clock, "social", "alice", "erin");
    put_in(&store, &clock, COLL, "eve", "frank");
    store
        .soft_delete_edge(
            EdgeRef::new(DB, T, COLL, "alice", "KNOWS", "carol"),
            clock.next_ordinal(),
        )
        .unwrap();

    assert_eq!(
        store.live_edges_of_node(D, T, COLL, "alice").unwrap(),
        vec![edge("alice", "bob"), edge("dave", "alice")]
    );
    assert_eq!(
        store.live_edges_of_node(D, T, "social", "alice").unwrap(),
        vec![edge("alice", "erin")]
    );
}
