use super::*;
use crate::engine::graph::edge_store::EdgeRef;

const DB: DatabaseId = DatabaseId::DEFAULT;
const T: TenantId = TenantId::new(1);

struct Fixture {
    store: EdgeStore,
    governor: Arc<MemoryGovernor>,
    _dir: tempfile::TempDir,
}

fn fixture() -> Fixture {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = EdgeStore::open(&dir.path().join("graph.redb")).expect("open store");
    store
        .put_edge_versioned(
            EdgeRef::new(DB, T, "g", "a", "L", "b"),
            b"",
            100,
            0,
            i64::MAX,
        )
        .expect("put");
    store
        .put_edge_versioned(
            EdgeRef::new(DB, T, "g", "a", "L", "c"),
            b"",
            200,
            0,
            i64::MAX,
        )
        .expect("put");
    Fixture {
        store,
        governor: crate::data::executor::core_loop::test_governor(),
        _dir: dir,
    }
}

fn key(cutoff_ordinal: i64) -> HistoricalCsrKey {
    HistoricalCsrKey {
        db: DB,
        tid: T,
        collection: Some("g".into()),
        cutoff_ordinal,
        valid_at_ms: None,
    }
}

fn source<'a>(f: &'a Fixture, applied_ordinal: i64, max_entries: usize) -> HistoricalCsrSource<'a> {
    HistoricalCsrSource {
        store: &f.store,
        governor: &f.governor,
        applied_ordinal,
        max_entries,
    }
}

#[test]
fn a_build_reads_the_edges_at_its_cut() {
    let f = fixture();
    let mut cache = HistoricalCsrCache::default();
    let csr = cache
        .get_or_build(key(150), source(&f, 1_000, 4))
        .expect("build");
    assert_eq!(csr.edge_count(), 1);
    let csr = cache
        .get_or_build(key(250), source(&f, 1_000, 4))
        .expect("build");
    assert_eq!(csr.edge_count(), 2);
    assert_eq!(cache.len(), 2);
}

#[test]
fn the_cache_keeps_at_most_max_entries_least_recent_first_out() {
    let f = fixture();
    let mut cache = HistoricalCsrCache::default();
    for cut in [110, 120, 130] {
        cache
            .get_or_build(key(cut), source(&f, 1_000, 2))
            .expect("build");
    }
    assert_eq!(cache.len(), 2);
    assert!(
        cache.get(&key(110)).is_none(),
        "the least recent is evicted"
    );
    // A hit makes 120 the most recent, so 130 goes next.
    cache
        .get_or_build(key(120), source(&f, 1_000, 2))
        .expect("hit");
    cache
        .get_or_build(key(140), source(&f, 1_000, 2))
        .expect("build");
    assert!(cache.get(&key(120)).is_some());
    assert!(cache.get(&key(130)).is_none());
}

#[test]
fn a_cut_above_the_applied_ordinal_is_answered_but_not_cached() {
    let f = fixture();
    let mut cache = HistoricalCsrCache::default();
    let csr = cache
        .get_or_build(key(500), source(&f, 300, 4))
        .expect("build");
    assert_eq!(csr.edge_count(), 2);
    assert!(
        cache.is_empty(),
        "a cut above the applied ordinal is not cached"
    );
    assert!(
        cache.get(&key(500)).is_some(),
        "the read that built it can use it"
    );
    cache
        .get_or_build(key(600), source(&f, 300, 4))
        .expect("build");
    assert!(
        cache.get(&key(500)).is_none(),
        "the next transient build replaces it"
    );
}

#[test]
fn a_version_at_or_below_a_cut_drops_that_cut_only() {
    let f = fixture();
    let mut cache = HistoricalCsrCache::default();
    for cut in [150, 250] {
        cache
            .get_or_build(key(cut), source(&f, 1_000, 4))
            .expect("build");
    }
    cache.note_version(DB, T, "g", 200);
    assert!(
        cache.get(&key(150)).is_some(),
        "a version above the cut leaves it"
    );
    assert!(
        cache.get(&key(250)).is_none(),
        "a version below the cut drops it"
    );
    cache.note_version(DB, T, "other", 0);
    assert!(
        cache.get(&key(150)).is_some(),
        "another collection leaves it"
    );
}

#[test]
fn invalidation_drops_by_collection_and_by_tenant() {
    let f = fixture();
    let mut cache = HistoricalCsrCache::default();
    cache
        .get_or_build(key(150), source(&f, 1_000, 4))
        .expect("build");
    cache.invalidate_collection(DB, T, "g");
    assert!(cache.is_empty());
    cache
        .get_or_build(key(150), source(&f, 1_000, 4))
        .expect("build");
    cache.invalidate_tenant(DB, TenantId::new(2));
    assert_eq!(cache.len(), 1, "another tenant leaves it");
    cache.invalidate_tenant(DB, T);
    assert!(cache.is_empty());
}

#[test]
fn a_node_deleted_after_the_cut_keeps_its_identity_and_labels_there() {
    let f = fixture();
    let bound = EdgeRef::new(DB, T, "g", "x", "L", "y").with_surrogates(
        nodedb_types::Surrogate::new(10),
        nodedb_types::Surrogate::new(20),
    );
    f.store
        .put_edge_versioned(bound, b"", 100, 0, i64::MAX)
        .expect("put");
    f.store
        .put_node_label_version(DB, T, "x", 90, None, &["Person".to_string()])
        .expect("label");
    f.store
        .soft_delete_edge(EdgeRef::new(DB, T, "g", "x", "L", "y"), 300)
        .expect("delete");
    f.store
        .put_node_label_version(DB, T, "x", 300, None, &[])
        .expect("unlabel");
    let mut cache = HistoricalCsrCache::default();
    let csr = cache
        .get_or_build(key(200), source(&f, 1_000, 4))
        .expect("build");
    assert_eq!(
        csr.node_surrogate("g", "x"),
        Some(nodedb_types::Surrogate::new(10))
    );
    let id = csr.node_id_raw("x").expect("x at the cut");
    assert_eq!(csr.node_labels(id), vec!["Person"]);
    let csr = cache
        .get_or_build(key(400), source(&f, 1_000, 4))
        .expect("build");
    assert!(csr.node_id_raw("x").is_none(), "x is gone after the delete");
}

#[test]
fn zero_max_entries_caches_nothing() {
    let f = fixture();
    let mut cache = HistoricalCsrCache::default();
    cache
        .get_or_build(key(150), source(&f, 1_000, 0))
        .expect("build");
    assert!(cache.is_empty());
}

/// A purge at a horizon drops the CSRs below it and keeps the rest.
#[test]
fn a_purge_drops_only_the_csrs_below_its_horizon() {
    let f = fixture();
    let mut cache = HistoricalCsrCache::default();
    for cut in [110, 150, 250] {
        cache
            .get_or_build(key(cut), source(&f, 1_000, 4))
            .expect("build");
    }
    cache.drop_below(150);
    assert!(cache.get(&key(110)).is_none());
    assert!(cache.get(&key(150)).is_some(), "a CSR at the horizon stays");
    assert!(cache.get(&key(250)).is_some());
}
