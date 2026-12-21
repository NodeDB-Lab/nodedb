use nodedb_types::{DatabaseId, TenantId};

use crate::engine::graph::edge_store::EdgeStore;
use crate::engine::graph::edge_store::stats::table::CollectionStats;
use crate::engine::graph::edge_store::temporal::keys::versioned_edge_key;
use crate::engine::graph::edge_store::temporal::payload::EdgeValuePayload;

const DB: DatabaseId = DatabaseId::DEFAULT;
const T1: TenantId = TenantId::new(1);
const T2: TenantId = TenantId::new(2);
const COLL: &str = "people";

fn make_store() -> (EdgeStore, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let store = EdgeStore::open(&dir.path().join("graph.redb")).unwrap();
    (store, dir)
}

fn put(store: &EdgeStore, src: &str, label: &str, dst: &str, sys: i64) {
    store
        .put_edge_versioned(
            crate::engine::graph::edge_store::temporal::keys::EdgeRef::new(
                DB, T1, COLL, src, label, dst,
            ),
            b"props",
            sys,
            0,
            i64::MAX,
        )
        .unwrap();
}

fn delete(store: &EdgeStore, src: &str, label: &str, dst: &str, sys: i64) {
    store
        .soft_delete_edge(
            crate::engine::graph::edge_store::temporal::keys::EdgeRef::new(
                DB, T1, COLL, src, label, dst,
            ),
            sys,
        )
        .unwrap();
}

fn stats(store: &EdgeStore) -> CollectionStats {
    store.collection_stats(DB.as_u64(), T1, COLL, None).unwrap()
}

// 1. Single put → counters show 1 edge / 2 nodes / 1 label.
#[test]
fn single_put_increments_counters() {
    let (store, _dir) = make_store();
    put(&store, "a", "L", "b", 100);
    let s = stats(&store);
    assert_eq!(s.edge_count, 1);
    assert_eq!(s.distinct_node_count, 2);
    assert_eq!(s.distinct_label_count, 1);
    assert_eq!(s.labels, vec![("L".to_string(), 1)]);
}

// 2. Two puts of the same edge at different system_from → no double-count.
#[test]
fn update_same_edge_no_double_count() {
    let (store, _dir) = make_store();
    put(&store, "a", "L", "b", 100);
    put(&store, "a", "L", "b", 200);
    let s = stats(&store);
    assert_eq!(s.edge_count, 1);
    assert_eq!(s.distinct_node_count, 2);
    assert_eq!(s.distinct_label_count, 1);
}

// 3. Two distinct edges, same label → 2 edges / 4 nodes / 1 label.
#[test]
fn two_edges_same_label() {
    let (store, _dir) = make_store();
    put(&store, "a", "L", "b", 100);
    put(&store, "c", "L", "d", 110);
    let s = stats(&store);
    assert_eq!(s.edge_count, 2);
    assert_eq!(s.distinct_node_count, 4);
    assert_eq!(s.distinct_label_count, 1);
    assert_eq!(s.labels, vec![("L".to_string(), 2)]);
}

// 4. Two distinct edges, same nodes, different labels → 2 edges / 2 nodes / 2 labels.
#[test]
fn two_edges_same_nodes_different_labels() {
    let (store, _dir) = make_store();
    put(&store, "a", "L1", "b", 100);
    put(&store, "a", "L2", "b", 110);
    let s = stats(&store);
    assert_eq!(s.edge_count, 2);
    assert_eq!(s.distinct_node_count, 2);
    assert_eq!(s.distinct_label_count, 2);
    let mut labels = s.labels.clone();
    labels.sort();
    assert_eq!(labels, vec![("L1".to_string(), 1), ("L2".to_string(), 1)]);
}

// 5. Self-loop (src == dst) → 1 edge / 1 node / 1 label.
#[test]
fn self_loop_counts_one_node() {
    let (store, _dir) = make_store();
    put(&store, "a", "L", "a", 100);
    let s = stats(&store);
    assert_eq!(s.edge_count, 1);
    assert_eq!(s.distinct_node_count, 1);
    assert_eq!(s.distinct_label_count, 1);
}

// 6. Put then soft_delete → 0/0/0/[].
#[test]
fn put_then_delete_zeroes_counters() {
    let (store, _dir) = make_store();
    put(&store, "a", "L", "b", 100);
    delete(&store, "a", "L", "b", 200);
    let s = stats(&store);
    assert_eq!(s.edge_count, 0);
    assert_eq!(s.distinct_node_count, 0);
    assert_eq!(s.distinct_label_count, 0);
    assert!(s.labels.is_empty());
}

// 7. soft_delete without prior live → counters unchanged (still zero).
#[test]
fn delete_without_prior_live_is_noop() {
    let (store, _dir) = make_store();
    delete(&store, "x", "L", "y", 100);
    let s = stats(&store);
    assert_eq!(s.edge_count, 0);
    assert_eq!(s.distinct_node_count, 0);
    assert_eq!(s.distinct_label_count, 0);
}

// 8. Cold-start rebuild: write via put_edge_raw (bypass counter), then
//    collection_stats triggers rebuild and returns correct counts.
//    Second call reads from cached summary row.
#[test]
fn cold_start_rebuild() {
    let (store, _dir) = make_store();

    // Insert directly, bypassing the counter hooks.
    let key = versioned_edge_key(COLL, "a", "L", "b", 100).unwrap();
    let payload = EdgeValuePayload::new(0, i64::MAX, b"p".to_vec())
        .encode()
        .unwrap();
    store.put_edge_raw(DB.as_u64(), T1, &key, &payload).unwrap();

    // First call: no summary row → triggers rebuild.
    let s1 = store.collection_stats(DB.as_u64(), T1, COLL, None).unwrap();
    assert_eq!(s1.edge_count, 1);
    assert_eq!(s1.distinct_node_count, 2);
    assert_eq!(s1.distinct_label_count, 1);

    // Second call: reads from cached summary (still correct).
    let s2 = store.collection_stats(DB.as_u64(), T1, COLL, None).unwrap();
    assert_eq!(s2, s1);
}

// 9. Multi-tenant isolation.
#[test]
fn multi_tenant_isolation() {
    let (store, _dir) = make_store();
    store
        .put_edge_versioned(
            crate::engine::graph::edge_store::temporal::keys::EdgeRef::new(
                DB, T1, COLL, "a", "L", "b",
            ),
            b"t1",
            100,
            0,
            i64::MAX,
        )
        .unwrap();
    store
        .put_edge_versioned(
            crate::engine::graph::edge_store::temporal::keys::EdgeRef::new(
                DB, T2, COLL, "x", "M", "y",
            ),
            b"t2",
            100,
            0,
            i64::MAX,
        )
        .unwrap();

    let s1 = store.collection_stats(DB.as_u64(), T1, COLL, None).unwrap();
    let s2 = store.collection_stats(DB.as_u64(), T2, COLL, None).unwrap();

    assert_eq!(s1.edge_count, 1);
    assert_eq!(s1.labels, vec![("L".to_string(), 1)]);

    assert_eq!(s2.edge_count, 1);
    assert_eq!(s2.labels, vec![("M".to_string(), 1)]);
}

// 10. tenant_stats returns one entry per collection, sorted deterministically.
#[test]
fn tenant_stats_one_entry_per_collection() {
    let (store, _dir) = make_store();
    store
        .put_edge_versioned(
            crate::engine::graph::edge_store::temporal::keys::EdgeRef::new(
                DB, T1, "alpha", "a", "L", "b",
            ),
            b"p",
            100,
            0,
            i64::MAX,
        )
        .unwrap();
    store
        .put_edge_versioned(
            crate::engine::graph::edge_store::temporal::keys::EdgeRef::new(
                DB, T1, "beta", "c", "L", "d",
            ),
            b"p",
            100,
            0,
            i64::MAX,
        )
        .unwrap();

    let mut all = store.tenant_stats(DB.as_u64(), T1, None).unwrap();
    all.sort_by(|a, b| a.collection.cmp(&b.collection));
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].collection, "alpha");
    assert_eq!(all[1].collection, "beta");
    assert_eq!(all[0].edge_count, 1);
    assert_eq!(all[1].edge_count, 1);
}
