use nodedb_types::{DatabaseId, TenantId};

use super::*;

const T: TenantId = TenantId::new(1);
const DB: DatabaseId = DatabaseId::DEFAULT;
const COLL: &str = "people";

fn make_store() -> (EdgeStore, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let store = EdgeStore::open(&dir.path().join("graph.redb")).unwrap();
    (store, dir)
}

fn e<'a>(src: &'a str, label: &'a str, dst: &'a str) -> EdgeRef<'a> {
    EdgeRef::new(DB, T, COLL, src, label, dst)
}

/// The reader's answer for `edge` alongside `get_edge`'s, each from a
/// fresh read transaction.
fn both(store: &EdgeStore, src: &str, dst: &str) -> (Option<Vec<u8>>, Option<Vec<u8>>) {
    let read = store
        .property_reader()
        .unwrap()
        .current(e(src, "L", dst))
        .unwrap();
    let get = store.get_edge(DB.as_u64(), T, COLL, src, "L", dst).unwrap();
    (read, get)
}

#[test]
fn property_reader_matches_get_edge_across_versions_and_sentinels() {
    let (store, _dir) = make_store();
    assert_eq!(both(&store, "a", "b"), (None, None));

    store
        .put_edge_versioned(e("a", "L", "b"), b"v1", 100, 100, i64::MAX)
        .unwrap();
    assert_eq!(
        both(&store, "a", "b"),
        (Some(b"v1".to_vec()), Some(b"v1".to_vec()))
    );

    store
        .put_edge_versioned(e("a", "L", "b"), b"v2", 200, 200, i64::MAX)
        .unwrap();
    assert_eq!(
        both(&store, "a", "b"),
        (Some(b"v2".to_vec()), Some(b"v2".to_vec()))
    );

    store.soft_delete_edge(e("a", "L", "b"), 300).unwrap();
    assert_eq!(both(&store, "a", "b"), (None, None));

    store
        .put_edge_versioned(e("a", "L", "b"), b"v3", 400, 400, i64::MAX)
        .unwrap();
    assert_eq!(
        both(&store, "a", "b"),
        (Some(b"v3".to_vec()), Some(b"v3".to_vec()))
    );

    store.gdpr_erase_edge(e("a", "L", "b"), 500).unwrap();
    assert_eq!(both(&store, "a", "b"), (None, None));
}

#[test]
fn property_reader_skips_a_truncate_hidden_version() {
    let (store, _dir) = make_store();
    store
        .put_edge_versioned(e("a", "L", "c"), b"old", 100, 100, i64::MAX)
        .unwrap();
    store.install_edge_cut(DB, T, COLL, 150).unwrap();
    assert_eq!(both(&store, "a", "c"), (None, None));

    store
        .put_edge_versioned(e("a", "L", "c"), b"new", 200, 200, i64::MAX)
        .unwrap();
    assert_eq!(
        both(&store, "a", "c"),
        (Some(b"new".to_vec()), Some(b"new".to_vec()))
    );
}

#[test]
fn one_property_reader_serves_many_edges() {
    let (store, _dir) = make_store();
    store
        .put_edge_versioned(e("a", "L", "b"), b"ab", 100, 100, i64::MAX)
        .unwrap();
    store
        .put_edge_versioned(e("a", "L", "c"), b"ac", 110, 110, i64::MAX)
        .unwrap();
    let mut reader = store.property_reader().unwrap();
    assert_eq!(
        reader.current(e("a", "L", "b")).unwrap(),
        Some(b"ab".to_vec())
    );
    assert_eq!(
        reader.current(e("a", "L", "c")).unwrap(),
        Some(b"ac".to_vec())
    );
    assert_eq!(reader.current(e("a", "L", "z")).unwrap(), None);
}

#[test]
fn latest_version_ordinal_reads_the_newest_version_of_one_edge() {
    let (store, _dir) = make_store();
    assert_eq!(
        store.latest_version_ordinal(e("a", "L", "b")).unwrap(),
        None
    );
    for sys in [100, 300, 200] {
        store
            .put_edge_versioned(e("a", "L", "b"), b"v", sys, sys, i64::MAX)
            .unwrap();
    }
    store
        .put_edge_versioned(e("a", "L", "bb"), b"v", 900, 900, i64::MAX)
        .unwrap();
    store
        .put_edge_versioned(e("a", "L", "c"), b"v", 40, 40, i64::MAX)
        .unwrap();
    store.soft_delete_edge(e("a", "L", "c"), 50).unwrap();
    assert_eq!(
        store.latest_version_ordinal(e("a", "L", "b")).unwrap(),
        Some(300)
    );
    assert_eq!(
        store.latest_version_ordinal(e("a", "L", "c")).unwrap(),
        Some(50),
        "a tombstone is a version"
    );
}

#[test]
fn put_and_ceiling_resolves_latest_at_cutoff() {
    let (store, _dir) = make_store();
    store
        .put_edge_versioned(e("a", "L", "b"), b"v1", 100, 100, i64::MAX)
        .unwrap();
    store
        .put_edge_versioned(e("a", "L", "b"), b"v2", 200, 200, i64::MAX)
        .unwrap();
    store
        .put_edge_versioned(e("a", "L", "b"), b"v3", 300, 300, i64::MAX)
        .unwrap();

    assert_eq!(
        store
            .ceiling_resolve_edge(e("a", "L", "b"), 99, None)
            .unwrap(),
        None
    );
    assert_eq!(
        store
            .ceiling_resolve_edge(e("a", "L", "b"), 100, None)
            .unwrap(),
        Some(b"v1".to_vec())
    );
    assert_eq!(
        store
            .ceiling_resolve_edge(e("a", "L", "b"), 250, None)
            .unwrap(),
        Some(b"v2".to_vec())
    );
    assert_eq!(
        store
            .ceiling_resolve_edge(e("a", "L", "b"), 1_000, None)
            .unwrap(),
        Some(b"v3".to_vec())
    );
}

#[test]
fn valid_time_filter_skips_nonmatching_versions() {
    let (store, _dir) = make_store();
    // v1: valid_time [0, 100)
    store
        .put_edge_versioned(e("a", "L", "b"), b"v1", 10, 0, 100)
        .unwrap();
    // v2: valid_time [200, 300)  — disjoint hole between 100 and 200
    store
        .put_edge_versioned(e("a", "L", "b"), b"v2", 20, 200, 300)
        .unwrap();

    assert_eq!(
        store
            .ceiling_resolve_edge(e("a", "L", "b"), 1_000, Some(150))
            .unwrap(),
        None
    );
    assert_eq!(
        store
            .ceiling_resolve_edge(e("a", "L", "b"), 1_000, Some(50))
            .unwrap(),
        Some(b"v1".to_vec())
    );
    assert_eq!(
        store
            .ceiling_resolve_edge(e("a", "L", "b"), 1_000, Some(250))
            .unwrap(),
        Some(b"v2".to_vec())
    );
}
