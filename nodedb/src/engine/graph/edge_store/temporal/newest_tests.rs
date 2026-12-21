use super::*;
use crate::engine::graph::edge_store::temporal::EdgeRef;
use crate::types::{DatabaseId, TenantId};

#[test]
fn an_edge_version_counts_toward_both_endpoint_homes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = EdgeStore::open(&dir.path().join("g.redb")).expect("open");
    let edge = EdgeRef::new(DatabaseId::DEFAULT, TenantId::new(1), "g", "a", "L", "b");
    store
        .put_edge_versioned(edge, b"", 40, i64::MIN, i64::MAX)
        .expect("put edge");
    store.soft_delete_edge(edge, 70).expect("delete edge");
    let src_home = VShardId::from_key(b"a");
    let dst_home = VShardId::from_key(b"b");
    assert_eq!(
        store
            .collection_newest_on_home(0, 1, "g", src_home)
            .expect("newest"),
        Some(70)
    );
    assert_eq!(
        store
            .collection_newest_on_home(0, 1, "g", dst_home)
            .expect("newest"),
        Some(70)
    );
    let rows = store.newest_by_home().expect("newest by home");
    assert!(rows.iter().all(|row| row.newest == 70));
    assert!(rows.iter().any(|row| row.vshard == src_home));
}
