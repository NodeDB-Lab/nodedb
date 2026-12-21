use nodedb_types::Surrogate;

use super::*;
use crate::engine::graph::edge_store::EdgeRef;

fn make_store() -> (EdgeStore, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let store = EdgeStore::open(&dir.path().join("graph.redb")).unwrap();
    (store, dir)
}

fn edge<'a>(src: &'a str, dst: &'a str) -> EdgeRef<'a> {
    EdgeRef::new(
        DatabaseId::DEFAULT,
        TenantId::new(1),
        "people",
        src,
        "knows",
        dst,
    )
}

#[test]
fn an_edge_write_persists_both_endpoints_identities() {
    let (store, _dir) = make_store();
    store
        .put_edge_versioned(
            edge("a", "b").with_surrogates(Surrogate::new(10), Surrogate::new(20)),
            b"{}",
            100,
            100,
            i64::MAX,
        )
        .unwrap();

    let mut out = store.scan_all_node_surrogates().unwrap();
    out.sort_by(|l, r| l.3.cmp(&r.3));
    assert_eq!(out.len(), 2);
    assert_eq!(
        (out[0].2.as_str(), out[0].3.as_str(), out[0].4),
        ("people", "a", 10)
    );
    assert_eq!(
        (out[1].2.as_str(), out[1].3.as_str(), out[1].4),
        ("people", "b", 20)
    );
}

/// A write with no identities to record must not invent one — the ZERO
/// sentinel is "unset", and storing it would put a node in the table that
/// can never intersect anything.
#[test]
fn a_write_without_surrogates_records_nothing() {
    let (store, _dir) = make_store();
    store
        .put_edge_versioned(edge("a", "b"), b"{}", 100, 100, i64::MAX)
        .unwrap();
    assert!(store.scan_all_node_surrogates().unwrap().is_empty());
}

#[test]
fn rebinding_a_node_overwrites_rather_than_duplicates() {
    let (store, _dir) = make_store();
    store
        .put_edge_versioned(
            edge("a", "b").with_surrogates(Surrogate::new(10), Surrogate::new(20)),
            b"{}",
            100,
            100,
            i64::MAX,
        )
        .unwrap();
    store
        .put_edge_versioned(
            edge("a", "c").with_surrogates(Surrogate::new(10), Surrogate::new(30)),
            b"{}",
            200,
            200,
            i64::MAX,
        )
        .unwrap();

    let out = store.scan_all_node_surrogates().unwrap();
    assert_eq!(out.len(), 3, "one row per (collection, node): {out:?}");
    assert_eq!(out.iter().filter(|r| r.3 == "a").count(), 1);
}

#[test]
fn deleting_a_node_drops_its_binding() {
    let (store, _dir) = make_store();
    store
        .put_edge_versioned(
            edge("a", "b").with_surrogates(Surrogate::new(10), Surrogate::new(20)),
            b"{}",
            100,
            100,
            i64::MAX,
        )
        .unwrap();
    store
        .delete_node_surrogate(DatabaseId::DEFAULT, TenantId::new(1), "people", "a")
        .unwrap();

    let out = store.scan_all_node_surrogates().unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].3, "b");
}

#[test]
fn collections_keep_independent_surrogates_for_shared_node() {
    let (store, _dir) = make_store();
    store
        .put_edge_versioned(
            EdgeRef::new(
                DatabaseId::DEFAULT,
                TenantId::new(1),
                "x1",
                "a",
                "knows",
                "c",
            )
            .with_surrogates(Surrogate::new(10), Surrogate::new(20)),
            b"{}",
            100,
            100,
            i64::MAX,
        )
        .unwrap();
    store
        .put_edge_versioned(
            EdgeRef::new(
                DatabaseId::DEFAULT,
                TenantId::new(1),
                "x2",
                "a",
                "knows",
                "c",
            )
            .with_surrogates(Surrogate::new(110), Surrogate::new(120)),
            b"{}",
            200,
            200,
            i64::MAX,
        )
        .unwrap();

    assert_eq!(
        store
            .node_surrogate(DatabaseId::DEFAULT, TenantId::new(1), "x1", "a")
            .unwrap(),
        Some(10)
    );
    assert_eq!(
        store
            .node_surrogate(DatabaseId::DEFAULT, TenantId::new(1), "x2", "a")
            .unwrap(),
        Some(110)
    );

    store
        .delete_node_surrogate(DatabaseId::DEFAULT, TenantId::new(1), "x2", "a")
        .unwrap();
    assert_eq!(
        store
            .node_surrogate(DatabaseId::DEFAULT, TenantId::new(1), "x1", "a")
            .unwrap(),
        Some(10)
    );
    assert_eq!(
        store
            .node_surrogate(DatabaseId::DEFAULT, TenantId::new(1), "x2", "a")
            .unwrap(),
        None
    );
}
