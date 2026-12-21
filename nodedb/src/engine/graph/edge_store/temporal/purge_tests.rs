use super::*;
use crate::engine::graph::edge_store::temporal::keys::EdgeRef;
use nodedb_types::DatabaseId;

const DB: DatabaseId = DatabaseId::DEFAULT;
const D: u64 = 0;

fn fresh_store() -> (tempfile::TempDir, EdgeStore) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("graph.redb");
    let store = EdgeStore::open(&path).unwrap();
    (dir, store)
}

fn put(store: &EdgeStore, edge: EdgeRef<'_>, system_from: i64) {
    store
        .put_edge_versioned(edge, b"v1", system_from, 0, i64::MAX)
        .unwrap();
}

fn count_edges(store: &EdgeStore, tid: TenantId, collection: &str) -> usize {
    let read_txn = store.db.begin_read().unwrap();
    let edges = read_txn.open_table(EDGES).unwrap();
    let low = (D, tid.as_u64(), "");
    let high = (D, tid.as_u64() + 1, "");
    edges
        .range(low..high)
        .unwrap()
        .filter_map(|r| {
            let (k, _) = r.ok()?;
            let (_d, _t, s) = k.value();
            let (c, ..) = parse_versioned_edge_key(s)?;
            (c == collection).then_some(())
        })
        .count()
}

fn delete(store: &EdgeStore, edge: EdgeRef<'_>, system_from: i64) {
    store.soft_delete_edge(edge, system_from).unwrap();
}

/// The version visible at the horizon stays; the one it superseded goes.
#[test]
fn purge_keeps_the_version_visible_at_the_horizon() {
    let (_dir, store) = fresh_store();
    let tid = TenantId::new(1);
    let edge = EdgeRef::new(DB, tid, "c", "a", "L", "b");
    for ms in [100i64, 200, 300] {
        put(&store, edge, ms_to_ordinal_upper(ms));
    }
    assert_eq!(count_edges(&store, tid, "c"), 3);

    let at_150 = store.purge_superseded_versions(D, tid, "c", 150).unwrap();
    assert_eq!(at_150, 0, "v@100 is the version a read at 150 sees");

    let at_250 = store.purge_superseded_versions(D, tid, "c", 250).unwrap();
    assert_eq!(at_250, 1, "v@100 is superseded by v@200 below the horizon");
    assert_eq!(count_edges(&store, tid, "c"), 2);
}

#[test]
fn purge_never_deletes_the_latest_live_version() {
    let (_dir, store) = fresh_store();
    let tid = TenantId::new(1);
    let edge = EdgeRef::new(DB, tid, "c", "a", "L", "b");
    put(&store, edge, ms_to_ordinal_upper(100));

    let purged = store
        .purge_superseded_versions(D, tid, "c", 10_000)
        .unwrap();
    assert_eq!(purged, 0);
    assert_eq!(count_edges(&store, tid, "c"), 1);
}

/// A tombstone at or below the horizon with nothing after it removes the
/// edge entirely. One followed by a later version stays.
#[test]
fn purge_removes_an_edge_deleted_below_the_horizon() {
    let (_dir, store) = fresh_store();
    let tid = TenantId::new(1);
    let gone = EdgeRef::new(DB, tid, "c", "a", "L", "b");
    put(&store, gone, ms_to_ordinal_upper(100));
    delete(&store, gone, ms_to_ordinal_upper(200));
    let back = EdgeRef::new(DB, tid, "c", "x", "L", "y");
    put(&store, back, ms_to_ordinal_upper(100));
    delete(&store, back, ms_to_ordinal_upper(200));
    put(&store, back, ms_to_ordinal_upper(400));

    let purged = store
        .purge_edge_versions_below(D, tid, "c", ms_to_ordinal_upper(300))
        .unwrap();
    assert_eq!(purged.versions, 3, "a->b whole, x->y's first version");
    assert_eq!(
        count_edges(&store, tid, "c"),
        2,
        "x->y keeps its tombstone and head"
    );
}

#[test]
fn purge_is_per_tenant_collection_scoped() {
    let (_dir, store) = fresh_store();
    let tid = TenantId::new(1);
    let other_tenant = TenantId::new(2);
    let e1 = EdgeRef::new(DB, tid, "c", "a", "L", "b");
    let e_other_tenant = EdgeRef::new(DB, other_tenant, "c", "a", "L", "b");
    let e_other_coll = EdgeRef::new(DB, tid, "d", "a", "L", "b");

    for ms in [100i64, 200, 300] {
        put(&store, e1, ms_to_ordinal_upper(ms));
        put(&store, e_other_tenant, ms_to_ordinal_upper(ms));
        put(&store, e_other_coll, ms_to_ordinal_upper(ms));
    }

    let purged = store.purge_superseded_versions(D, tid, "c", 250).unwrap();
    assert_eq!(purged, 1);
    assert_eq!(count_edges(&store, tid, "c"), 2);
    assert_eq!(count_edges(&store, tid, "d"), 3);
    assert_eq!(count_edges(&store, other_tenant, "c"), 3);
}

#[test]
fn purge_is_idempotent() {
    let (_dir, store) = fresh_store();
    let tid = TenantId::new(1);
    let edge = EdgeRef::new(DB, tid, "c", "a", "L", "b");
    for ms in [100i64, 200, 300] {
        put(&store, edge, ms_to_ordinal_upper(ms));
    }
    let first = store.purge_superseded_versions(D, tid, "c", 250).unwrap();
    let second = store.purge_superseded_versions(D, tid, "c", 250).unwrap();
    assert_eq!(first, 1);
    assert_eq!(second, 0);
}

/// A TRUNCATE cut shadowed by a newer cut at or below the horizon goes.
#[test]
fn purge_removes_shadowed_cuts() {
    let (_dir, store) = fresh_store();
    let tid = TenantId::new(1);
    store.install_edge_cut(DB, tid, "c", 1_000).unwrap();
    store.install_edge_cut(DB, tid, "c", 2_000).unwrap();
    store.install_edge_cut(DB, tid, "c", 9_000).unwrap();
    let purged = store.purge_edge_versions_below(D, tid, "c", 5_000).unwrap();
    assert_eq!(purged.cuts, 1, "only the cut at 1000 is shadowed at 5000");
    let again = store.purge_edge_versions_below(D, tid, "c", 5_000).unwrap();
    assert_eq!(again.cuts, 0);
}
