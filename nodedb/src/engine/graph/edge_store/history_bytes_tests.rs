use nodedb_types::DatabaseId;

use super::*;
use crate::engine::graph::edge_store::EdgeRef;

#[test]
fn the_bytes_grow_with_versions_and_stay_in_their_collection() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = EdgeStore::open(&dir.path().join("graph.redb")).expect("open");
    let tid = TenantId::new(1);
    let edge = EdgeRef::new(DatabaseId::DEFAULT, tid, "c", "a", "L", "b");
    store
        .put_edge_versioned(edge, b"v", 10, 0, i64::MAX)
        .expect("put");
    let one = store.collection_version_bytes(0, tid, "c").expect("bytes");
    store
        .put_edge_versioned(edge, b"v", 20, 0, i64::MAX)
        .expect("put");
    let two = store.collection_version_bytes(0, tid, "c").expect("bytes");
    assert!(one > 0 && two > one);
    assert_eq!(
        store.collection_version_bytes(0, tid, "cc").expect("bytes"),
        0
    );
}
