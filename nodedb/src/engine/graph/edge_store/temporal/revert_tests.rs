use nodedb_types::{DatabaseId, Surrogate, TenantId};
use redb::{ReadableDatabase, ReadableTable};

use super::*;
use crate::engine::graph::edge_store::stats::table::CollectionStats;
use crate::engine::graph::edge_store::temporal::write::VersionStamp;

const T: TenantId = TenantId::new(1);
const DB: DatabaseId = DatabaseId::DEFAULT;
const COLL: &str = "people";

fn make_store() -> (EdgeStore, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = EdgeStore::open(&dir.path().join("graph.redb")).expect("open edge store");
    (store, dir)
}

fn e<'a>(src: &'a str, dst: &'a str) -> EdgeRef<'a> {
    EdgeRef::new(DB, T, COLL, src, "L", dst)
}

fn version_count(store: &EdgeStore) -> usize {
    let txn = store.db.begin_read().expect("begin read");
    let edges = txn.open_table(EDGES).expect("open edges");
    let reverse = txn.open_table(REVERSE_EDGES).expect("open reverse");
    let forward = edges.iter().expect("iter edges").count();
    let backward = reverse.iter().expect("iter reverse").count();
    assert_eq!(forward, backward, "every version has its reverse entry");
    forward
}

fn stats(store: &EdgeStore) -> CollectionStats {
    store
        .collection_stats(DB.as_u64(), T, COLL, None)
        .expect("collection stats")
}

#[test]
fn removing_an_inserted_version_leaves_no_trace_at_any_system_time() {
    let (store, _dir) = make_store();
    store
        .put_edge_versioned(e("a", "b"), b"v1", 100, 100, i64::MAX)
        .expect("seed");
    let before = stats(&store);

    let written = store
        .put_edge_version_recorded(
            e("a", "b").with_surrogates(Surrogate::new(7), Surrogate::new(8)),
            b"v2",
            VersionStamp::at(200),
            200,
            i64::MAX,
            true,
        )
        .expect("write");
    store
        .remove_edge_version(e("a", "b"), &written)
        .expect("remove");

    assert_eq!(version_count(&store), 1, "only the seeded version remains");
    for as_of in [150, 200, 250, i64::MAX] {
        assert_eq!(
            store
                .ceiling_resolve_edge(e("a", "b"), as_of, None)
                .expect("read"),
            Some(b"v1".to_vec()),
            "the edge reads as seeded at system time {as_of}"
        );
    }
    assert_eq!(stats(&store), before);
    assert!(
        store
            .scan_all_node_surrogates()
            .expect("scan bindings")
            .is_empty(),
        "the bindings the write set are gone"
    );
}

#[test]
fn removing_a_tombstone_restores_the_live_edge_and_its_counters() {
    let (store, _dir) = make_store();
    store
        .put_edge_versioned(e("a", "b"), b"v1", 100, 100, i64::MAX)
        .expect("seed");
    let before = stats(&store);

    let written = store
        .soft_delete_edge_recorded(e("a", "b"), VersionStamp::at(200), true)
        .expect("tombstone");
    assert_eq!(written.counted, Some(EdgeCountChange::Removed));
    store
        .remove_edge_version(e("a", "b"), &written)
        .expect("remove");

    assert_eq!(version_count(&store), 1);
    assert_eq!(
        store
            .ceiling_resolve_edge(e("a", "b"), 300, None)
            .expect("read"),
        Some(b"v1".to_vec())
    );
    assert_eq!(stats(&store), before);
}

#[test]
fn removing_a_first_insert_uncounts_the_edge() {
    let (store, _dir) = make_store();
    let written = store
        .put_edge_version_recorded(
            e("a", "b"),
            b"v1",
            VersionStamp::at(100),
            100,
            i64::MAX,
            true,
        )
        .expect("write");
    assert_eq!(written.counted, Some(EdgeCountChange::Added));
    store
        .remove_edge_version(e("a", "b"), &written)
        .expect("remove");

    assert_eq!(version_count(&store), 0);
    let after = stats(&store);
    assert_eq!(after.edge_count, 0);
    assert_eq!(after.distinct_node_count, 0);
    assert_eq!(after.distinct_label_count, 0);
}

#[test]
fn removing_a_version_that_replaced_one_at_the_same_key_restores_it() {
    let (store, _dir) = make_store();
    store
        .put_edge_versioned(e("a", "b"), b"v1", 100, 100, i64::MAX)
        .expect("seed");
    let written = store
        .put_edge_version_recorded(
            e("a", "b"),
            b"v2",
            VersionStamp::at(100),
            100,
            i64::MAX,
            true,
        )
        .expect("overwrite");
    store
        .remove_edge_version(e("a", "b"), &written)
        .expect("remove");

    assert_eq!(
        store
            .ceiling_resolve_edge(e("a", "b"), 100, None)
            .expect("read"),
        Some(b"v1".to_vec())
    );
}

#[test]
fn removing_a_write_restores_the_binding_it_replaced() {
    let (store, _dir) = make_store();
    store
        .put_edge_versioned(
            e("a", "b").with_surrogates(Surrogate::new(1), Surrogate::new(2)),
            b"v1",
            100,
            100,
            i64::MAX,
        )
        .expect("seed");
    let written = store
        .put_edge_version_recorded(
            e("a", "c").with_surrogates(Surrogate::new(9), Surrogate::new(3)),
            b"v1",
            VersionStamp::at(200),
            200,
            i64::MAX,
            true,
        )
        .expect("write");
    store
        .remove_edge_version(e("a", "c"), &written)
        .expect("remove");

    let mut bindings: Vec<(String, u32)> = store
        .scan_all_node_surrogates()
        .expect("scan bindings")
        .into_iter()
        .map(|record| (record.3, record.4))
        .collect();
    bindings.sort();
    assert_eq!(bindings, vec![("a".to_string(), 1), ("b".to_string(), 2)]);
}

#[test]
fn removing_a_destination_replica_write_drops_the_zero_summary_it_created() {
    let (store, _dir) = make_store();
    let written = store
        .put_edge_version_recorded(
            e("a", "b"),
            b"v1",
            VersionStamp::at(100),
            100,
            i64::MAX,
            false,
        )
        .expect("write");
    assert!(written.summary_created);
    store
        .remove_edge_version(e("a", "b"), &written)
        .expect("remove");

    let txn = store.db.begin_read().expect("begin read");
    let table = txn.open_table(GRAPH_STATS).expect("open stats");
    assert_eq!(table.iter().expect("iter stats").count(), 0);
}
