use nodedb_types::Surrogate;

use super::*;

fn open_temp() -> (SparseEngine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let engine = SparseEngine::open(&dir.path().join("v.redb")).unwrap();
    (engine, dir)
}

fn key(surrogate: u32) -> StorageKey {
    StorageKey::for_surrogate(Surrogate::new(surrogate))
}

fn idx_entry<'a>(
    coll: &'a str,
    field: &'a str,
    value: &'a str,
    doc_id: &'a StorageKey,
    sys_from: i64,
) -> VersionedIndexEntry<'a> {
    VersionedIndexEntry {
        database_id: 1,
        tenant: 1,
        coll,
        field,
        value,
        doc_id,
        sys_from,
    }
}

#[test]
fn index_lookup_honors_cutoff_and_tombstone() {
    let (e, _d) = open_temp();
    let u1 = key(1);
    let u2 = key(2);
    e.versioned_index_put(idx_entry("c", "email", "a@x", &u1, 100))
        .unwrap();
    e.versioned_index_put(idx_entry("c", "email", "a@x", &u2, 150))
        .unwrap();
    e.versioned_index_tombstone(idx_entry("c", "email", "a@x", &u1, 200))
        .unwrap();

    let at_120 = e
        .versioned_index_lookup_as_of(1, 1, "c", "email", "a@x", Some(120))
        .unwrap();
    assert_eq!(at_120, vec![u1]);

    let at_175 = e
        .versioned_index_lookup_as_of(1, 1, "c", "email", "a@x", Some(175))
        .unwrap();
    assert_eq!(at_175.len(), 2);

    let at_250 = e
        .versioned_index_lookup_as_of(1, 1, "c", "email", "a@x", Some(250))
        .unwrap();
    assert_eq!(at_250, vec![u2]);
}

#[test]
fn versioned_index_remove_in_txn_removes_entry() {
    let (e, _d) = open_temp();
    let u1 = key(1);
    e.versioned_index_put(idx_entry("c", "email", "a@x", &u1, 100))
        .unwrap();
    let before = e
        .versioned_index_lookup_as_of(1, 1, "c", "email", "a@x", Some(150))
        .unwrap();
    assert_eq!(before, vec![u1]);

    let txn = e.db.begin_write().unwrap();
    e.versioned_index_remove_in_txn(&txn, idx_entry("c", "email", "a@x", &u1, 100))
        .unwrap();
    txn.commit().unwrap();

    let after = e
        .versioned_index_lookup_as_of(1, 1, "c", "email", "a@x", Some(150))
        .unwrap();
    assert!(after.is_empty());
}

#[test]
fn versioned_index_remove_in_txn_on_missing_key_is_ok() {
    let (e, _d) = open_temp();
    let u9 = key(9);
    let txn = e.db.begin_write().unwrap();
    let r = e.versioned_index_remove_in_txn(&txn, idx_entry("c", "email", "nobody@x", &u9, 999));
    assert!(r.is_ok());
    txn.commit().unwrap();
}

#[test]
fn lookup_is_exact_on_values_holding_a_colon() {
    let (e, _d) = open_temp();
    let u1 = key(1);
    let u2 = key(2);
    e.versioned_index_put(idx_entry("c", "f", "a", &u1, 100))
        .unwrap();
    e.versioned_index_put(idx_entry("c", "f", "a:b", &u2, 100))
        .unwrap();
    assert_eq!(
        e.versioned_index_lookup_as_of(1, 1, "c", "f", "a", None)
            .unwrap(),
        vec![u1]
    );
    assert_eq!(
        e.versioned_index_lookup_as_of(1, 1, "c", "f", "a:b", None)
            .unwrap(),
        vec![u2]
    );
}

#[test]
fn lookup_returns_every_match() {
    let (e, _d) = open_temp();
    let ids: Vec<StorageKey> = (1..=1500).map(key).collect();
    for id in &ids {
        e.versioned_index_put(idx_entry("c", "f", "v", id, 100))
            .unwrap();
    }
    let got = e
        .versioned_index_lookup_as_of(1, 1, "c", "f", "v", None)
        .unwrap();
    assert_eq!(got.len(), 1500, "no silent truncation");
}

#[test]
fn range_lookup_honors_bounds_and_cut() {
    let (e, _d) = open_temp();
    let (u1, u2, u3, u4) = (key(1), key(2), key(3), key(4));
    e.versioned_index_put(idx_entry("c", "age", "025", &u1, 100))
        .unwrap();
    e.versioned_index_put(idx_entry("c", "age", "030", &u2, 100))
        .unwrap();
    e.versioned_index_put(idx_entry("c", "age", "035", &u3, 100))
        .unwrap();
    e.versioned_index_put(idx_entry("c", "age", "040", &u4, 100))
        .unwrap();
    // Row 2 moves from 030 to 045 at 200.
    e.versioned_index_tombstone(idx_entry("c", "age", "030", &u2, 200))
        .unwrap();
    e.versioned_index_put(idx_entry("c", "age", "045", &u2, 200))
        .unwrap();
    let range = |cut: Option<i64>| {
        e.versioned_index_range_as_of(VersionedIndexRange {
            database_id: 1,
            tenant: 1,
            coll: "c",
            field: "age",
            lower: Some("025"),
            upper: Some("036"),
            sys_cutoff: cut,
        })
        .unwrap()
    };
    assert_eq!(
        range(Some(150)),
        vec![
            ("025".to_string(), u1),
            ("030".to_string(), u2),
            ("035".to_string(), u3)
        ]
    );
    assert_eq!(
        range(None),
        vec![("025".to_string(), u1), ("035".to_string(), u3)]
    );
}

#[test]
fn range_upper_is_exclusive_and_prefix_values_stay_in() {
    let (e, _d) = open_temp();
    let (u1, u2) = (key(1), key(2));
    e.versioned_index_put(idx_entry("c", "f", "a", &u1, 100))
        .unwrap();
    e.versioned_index_put(idx_entry("c", "f", "a!", &u2, 100))
        .unwrap();
    let got = e
        .versioned_index_range_as_of(VersionedIndexRange {
            database_id: 1,
            tenant: 1,
            coll: "c",
            field: "f",
            lower: None,
            upper: Some("a!"),
            sys_cutoff: None,
        })
        .unwrap();
    assert_eq!(got, vec![("a".to_string(), u1)]);
}

#[test]
fn tombstone_document_hides_every_live_entry_of_the_row() {
    let (e, _d) = open_temp();
    let (u1, u2) = (key(1), key(2));
    e.versioned_index_put(idx_entry("c", "f", "x", &u1, 100))
        .unwrap();
    e.versioned_index_put(idx_entry("c", "g", "y", &u1, 100))
        .unwrap();
    e.versioned_index_put(idx_entry("c", "f", "x", &u2, 100))
        .unwrap();
    let txn = e.db.begin_write().unwrap();
    let mut gone = e
        .versioned_index_tombstone_document_in_txn(&txn, 1, 1, "c", &u1, 200)
        .unwrap();
    txn.commit().unwrap();
    gone.sort();
    assert_eq!(
        gone,
        vec![
            ("f".to_string(), "x".to_string()),
            ("g".to_string(), "y".to_string())
        ]
    );
    assert_eq!(
        e.versioned_index_lookup_as_of(1, 1, "c", "f", "x", None)
            .unwrap(),
        vec![u2]
    );
    assert_eq!(
        e.versioned_index_lookup_as_of(1, 1, "c", "f", "x", Some(150))
            .unwrap(),
        vec![u1, u2]
    );
}
