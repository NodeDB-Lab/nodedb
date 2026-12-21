use nodedb_types::Surrogate;

use super::*;
use crate::engine::sparse::btree_versioned::VersionedPut;

const COLL: &str = "c";

fn put(engine: &SparseEngine, surrogate: u32, sys_from: i64, valid: (i64, i64), body: &[u8]) {
    engine
        .versioned_put(VersionedPut {
            database_id: 0,
            tenant: 1,
            coll: COLL,
            doc_id: &StorageKey::for_surrogate(Surrogate::new(surrogate)),
            sys_from,
            valid_from_ms: valid.0,
            valid_until_ms: valid.1,
            body,
        })
        .expect("versioned put");
}

fn engine() -> (tempfile::TempDir, SparseEngine) {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = SparseEngine::open(&dir.path().join("sparse.redb")).expect("open");
    (dir, engine)
}

/// Each scanned row carries the stamps of the version the cut sees.
#[test]
fn a_stamped_scan_carries_each_visible_version_stamps() {
    let (_dir, engine) = engine();
    put(&engine, 1, 100, (5, 50), b"a1");
    put(&engine, 1, 300, (i64::MIN, i64::MAX), b"a2");
    put(&engine, 2, 200, (i64::MIN, i64::MAX), b"b1");
    let scan = |sys_cutoff| StampedScan {
        database_id: 0,
        tenant: 1,
        coll: COLL,
        sys_cutoff,
        limit: 16,
    };

    let at_250 = engine
        .versioned_scan_stamped_after(scan(Some(250)), None)
        .expect("scan");
    let stamps: Vec<(i64, i64, i64, Vec<u8>)> = at_250
        .iter()
        .map(|v| {
            (
                v.sys_from,
                v.valid_from_ms,
                v.valid_until_ms,
                v.body.clone(),
            )
        })
        .collect();
    assert_eq!(
        stamps,
        vec![
            (100, 5, 50, b"a1".to_vec()),
            (200, i64::MIN, i64::MAX, b"b1".to_vec())
        ]
    );
    let current = engine
        .versioned_scan_stamped_after(scan(None), None)
        .expect("scan");
    assert_eq!(current[0].sys_from, 300);
}

/// A point read answers the visible version's stamps, and nothing for a
/// row the cut does not see.
#[test]
fn a_stamped_get_answers_the_visible_version() {
    let (_dir, engine) = engine();
    put(&engine, 7, 100, (i64::MIN, i64::MAX), b"old");
    put(&engine, 7, 300, (i64::MIN, i64::MAX), b"new");
    let doc_id = StorageKey::for_surrogate(Surrogate::new(7));
    let get = |cut| {
        engine
            .versioned_get_stamped(0, 1, COLL, &doc_id, cut)
            .expect("get")
    };
    assert_eq!(
        get(Some(200)).map(|v| (v.sys_from, v.body)),
        Some((100, b"old".to_vec()))
    );
    assert_eq!(get(None).map(|v| v.sys_from), Some(300));
    assert_eq!(get(Some(50)), None);
}

/// The validity below an ordinal skips a version stored at the ordinal
/// itself, so a re-stamp of that ordinal reads the same predecessor.
#[test]
fn the_validity_below_an_ordinal_skips_the_version_at_it() {
    let (_dir, engine) = engine();
    put(&engine, 9, 100, (100, 200), b"first");
    put(&engine, 9, 300, (100, 300), b"moved");
    let doc_id = StorageKey::for_surrogate(Surrogate::new(9));
    let txn = engine.begin_write().expect("write txn");
    let below = |sys_from| {
        engine
            .versioned_validity_below_in_txn(&txn, 0, 1, COLL, &doc_id, sys_from)
            .expect("read")
    };
    assert_eq!(below(300), Some((100, 200)));
    assert_eq!(below(301), Some((100, 300)));
    assert_eq!(below(100), None);
    assert_eq!(below(i64::MIN), None);
}
