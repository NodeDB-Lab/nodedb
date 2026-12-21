use super::super::keys::EdgeRef;
use super::*;
use nodedb_types::DatabaseId;

const T: TenantId = TenantId::new(1);
const DB: DatabaseId = DatabaseId::DEFAULT;
const D: u64 = 0;

fn make_store() -> (EdgeStore, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = EdgeStore::open(&dir.path().join("graph.redb")).expect("open store");
    (store, dir)
}

fn put(store: &EdgeStore, coll: &str, src: &str, dst: &str, ord: i64, valid: (i64, i64)) {
    store
        .put_edge_versioned(
            EdgeRef::new(DB, T, coll, src, "L", dst),
            b"p",
            ord,
            valid.0,
            valid.1,
        )
        .expect("put edge");
}

fn pairs(records: &[CutEdge]) -> Vec<(String, String)> {
    records
        .iter()
        .map(|r| (r.src.clone(), r.dst.clone()))
        .collect()
}

#[test]
fn a_cutoff_reads_the_versions_live_at_it() {
    let (store, _dir) = make_store();
    put(&store, "g", "a", "b", 100, (0, i64::MAX));
    put(&store, "g", "a", "c", 200, (0, i64::MAX));
    store
        .soft_delete_edge(EdgeRef::new(DB, T, "g", "a", "L", "b"), 300)
        .expect("delete");
    let at = |cut| {
        pairs(
            &store
                .scan_collection_as_of(D, T, "g", None, cut, None)
                .expect("scan"),
        )
    };
    assert_eq!(at(150), vec![("a".into(), "b".into())]);
    assert_eq!(
        at(250),
        vec![("a".into(), "b".into()), ("a".into(), "c".into())]
    );
    assert_eq!(at(350), vec![("a".into(), "c".into())]);
}

#[test]
fn only_the_named_collection_and_tenant_are_read() {
    let (store, _dir) = make_store();
    put(&store, "g", "a", "b", 100, (0, i64::MAX));
    put(&store, "g2", "x", "y", 100, (0, i64::MAX));
    put(&store, "h", "p", "q", 100, (0, i64::MAX));
    store
        .put_edge_versioned(
            EdgeRef::new(DB, TenantId::new(2), "g", "m", "L", "n"),
            b"p",
            100,
            0,
            i64::MAX,
        )
        .expect("put other tenant");
    let records = store
        .scan_collection_as_of(D, T, "g", None, i64::MAX, None)
        .expect("scan");
    assert_eq!(pairs(&records), vec![("a".into(), "b".into())]);
}

#[test]
fn a_cut_carries_the_identities_its_version_recorded() {
    let (store, _dir) = make_store();
    store
        .put_edge_versioned(
            EdgeRef::new(DB, T, "g", "a", "L", "b")
                .with_surrogates(Surrogate::new(10), Surrogate::new(20)),
            b"p",
            100,
            0,
            i64::MAX,
        )
        .expect("put edge");
    store
        .soft_delete_edge(EdgeRef::new(DB, T, "g", "a", "L", "b"), 200)
        .expect("delete");
    let records = store
        .scan_collection_as_of(D, T, "g", None, 150, None)
        .expect("scan");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].src_surrogate, Some(Surrogate::new(10)));
    assert_eq!(records[0].dst_surrogate, Some(Surrogate::new(20)));
    assert!(
        store
            .scan_collection_as_of(D, T, "g", None, 250, None)
            .expect("scan")
            .is_empty()
    );
}

#[test]
fn valid_time_passes_over_versions_that_do_not_contain_it() {
    let (store, _dir) = make_store();
    put(&store, "g", "a", "b", 100, (10, 20));
    put(&store, "g", "a", "b", 200, (30, 40));
    put(&store, "g", "a", "c", 100, (10, 20));
    let at = |vt| {
        pairs(
            &store
                .scan_collection_as_of(D, T, "g", None, i64::MAX, Some(vt))
                .expect("scan"),
        )
    };
    assert_eq!(
        at(15),
        vec![("a".into(), "b".into()), ("a".into(), "c".into())]
    );
    assert_eq!(at(35), vec![("a".into(), "b".into())]);
    assert!(at(25).is_empty());
}

#[test]
fn a_label_filter_keeps_only_that_label() {
    let (store, _dir) = make_store();
    put(&store, "g", "a", "b", 100, (0, i64::MAX));
    store
        .put_edge_versioned(
            EdgeRef::new(DB, T, "g", "a", "M", "c"),
            b"p",
            100,
            0,
            i64::MAX,
        )
        .expect("put");
    let records = store
        .scan_collection_as_of(D, T, "g", Some("M"), i64::MAX, None)
        .expect("scan");
    assert_eq!(pairs(&records), vec![("a".into(), "c".into())]);
}

#[test]
fn a_negative_cutoff_is_refused() {
    let (store, _dir) = make_store();
    assert!(
        store
            .scan_collection_as_of(D, T, "g", None, -1, None)
            .is_err()
    );
}
