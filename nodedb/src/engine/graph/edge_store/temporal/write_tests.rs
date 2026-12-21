use nodedb_types::{DatabaseId, TenantId};

use super::*;
use crate::engine::graph::edge_store::temporal::keys::versioned_edge_key;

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

/// A cross-shard edge's two homes can share one core and one store. The
/// home that does not account the edge applies the version first, and
/// the accounting home's second apply of the same version still counts
/// the change it makes.
#[test]
fn a_second_apply_of_one_version_counts_its_change() {
    let (store, _dir) = make_store();
    let first = store
        .put_edge_version_recorded(
            e("a", "L", "b"),
            b"v1",
            VersionStamp::at(100),
            0,
            i64::MAX,
            false,
        )
        .unwrap();
    assert_eq!(first.counted, None, "the other home accounts nothing");
    let second = store
        .put_edge_version_recorded(
            e("a", "L", "b"),
            b"v1",
            VersionStamp::at(100),
            0,
            i64::MAX,
            true,
        )
        .unwrap();
    assert_eq!(second.counted, Some(EdgeCountChange::Added));
    assert!(!second.was_live);
    assert!(second.prior_forward.is_some(), "the key held the version");

    let first = store
        .soft_delete_edge_recorded(e("a", "L", "b"), VersionStamp::at(200), false)
        .unwrap();
    assert!(first.ended_live_edge());
    let second = store
        .soft_delete_edge_recorded(e("a", "L", "b"), VersionStamp::at(200), true)
        .unwrap();
    assert_eq!(second.counted, Some(EdgeCountChange::Removed));
    assert!(second.ended_live_edge());

    let again = store
        .soft_delete_edge_recorded(e("a", "L", "b"), VersionStamp::at(300), true)
        .unwrap();
    assert_eq!(
        again.counted, None,
        "a tombstone over a tombstone ends nothing"
    );
    assert!(!again.ended_live_edge());
}

#[test]
fn soft_delete_shadows_prior_version() {
    let (store, _dir) = make_store();
    store
        .put_edge_versioned(e("a", "L", "b"), b"v1", 100, 100, i64::MAX)
        .unwrap();
    store.soft_delete_edge(e("a", "L", "b"), 200).unwrap();

    assert_eq!(
        store
            .ceiling_resolve_edge(e("a", "L", "b"), 150, None)
            .unwrap(),
        Some(b"v1".to_vec())
    );
    assert_eq!(
        store
            .ceiling_resolve_edge(e("a", "L", "b"), 200, None)
            .unwrap(),
        None
    );
    assert_eq!(
        store
            .ceiling_resolve_edge(e("a", "L", "b"), 1_000, None)
            .unwrap(),
        None
    );
}

#[test]
fn gdpr_erase_distinct_from_tombstone_but_both_hide() {
    let (store, _dir) = make_store();
    store
        .put_edge_versioned(e("a", "L", "b"), b"v1", 100, 100, i64::MAX)
        .unwrap();
    store.gdpr_erase_edge(e("a", "L", "b"), 200).unwrap();

    assert_eq!(
        store
            .ceiling_resolve_edge(e("a", "L", "b"), 150, None)
            .unwrap(),
        Some(b"v1".to_vec())
    );
    assert_eq!(
        store
            .ceiling_resolve_edge(e("a", "L", "b"), 300, None)
            .unwrap(),
        None
    );

    // Raw read confirms the sentinel byte is 0xFE, distinct from 0xFF.
    let key = versioned_edge_key(COLL, "a", "L", "b", 200).unwrap();
    let txn = store.db.begin_read().unwrap();
    let table = txn.open_table(EDGES).unwrap();
    let val = table
        .get((DB.as_u64(), T.as_u64(), key.as_str()))
        .unwrap()
        .unwrap();
    assert_eq!(val.value(), GDPR_ERASURE_SENTINEL);
    assert_ne!(val.value(), TOMBSTONE_SENTINEL);
}

#[test]
fn reverse_index_is_versioned_symmetrically() {
    let (store, _dir) = make_store();
    store
        .put_edge_versioned(e("a", "L", "b"), b"v1", 100, 100, i64::MAX)
        .unwrap();

    let rev_key = versioned_edge_key(COLL, "b", "L", "a", 100).unwrap();
    let txn = store.db.begin_read().unwrap();
    let table = txn.open_table(REVERSE_EDGES).unwrap();
    let val = table
        .get((DB.as_u64(), T.as_u64(), rev_key.as_str()))
        .unwrap()
        .unwrap();
    assert!(val.value().is_empty());

    // Payload encoding check.
    let p = EdgeValuePayload::new(0, i64::MAX, b"x".to_vec());
    assert_eq!(p.encode().unwrap()[0], 0x95);
}

#[test]
fn close_referrer_edge_appends_closed_version() {
    let (store, _dir) = make_store();
    store
        .put_edge_versioned(e("a", "L", "b"), b"props", 100, 100, i64::MAX)
        .unwrap();

    // Close at system=200, valid_until=500.
    let closed = store
        .close_referrer_edge(e("a", "L", "b"), 200, 500)
        .unwrap();
    assert!(closed);

    // Read inside the closed valid interval still returns the props.
    assert_eq!(
        store
            .ceiling_resolve_edge(e("a", "L", "b"), 1_000, Some(300))
            .unwrap(),
        Some(b"props".to_vec())
    );
}

#[test]
fn close_referrer_edge_noop_when_already_closed_or_absent() {
    let (store, _dir) = make_store();
    // No prior version → false.
    let r = store
        .close_referrer_edge(e("missing", "L", "x"), 100, 200)
        .unwrap();
    assert!(!r);

    // Tombstoned referent → false.
    store
        .put_edge_versioned(e("a", "L", "b"), b"p", 50, 50, i64::MAX)
        .unwrap();
    store.soft_delete_edge(e("a", "L", "b"), 60).unwrap();
    let r = store
        .close_referrer_edge(e("a", "L", "b"), 200, 100)
        .unwrap();
    assert!(!r);
}
