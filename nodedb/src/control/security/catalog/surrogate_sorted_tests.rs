use super::*;
use crate::control::security::catalog::surrogate_scope::fwd_key;
use redb::{ReadableDatabase, TableDefinition};

const FWD: TableDefinition<&[u8], u32> = TableDefinition::new("fwd");
const REV: TableDefinition<u128, &[u8]> = TableDefinition::new("rev");

fn db() -> (tempfile::TempDir, redb::Database) {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = redb::Database::create(dir.path().join("t.redb")).expect("create");
    (dir, db)
}

#[test]
fn keys_sort_dedupe_and_keep_the_first_occurrence() {
    let pks: [&[u8]; 4] = [b"b", b"a", b"b", b"c"];
    let keys = SortedKeys::new(3, pks.iter().copied());
    assert_eq!(keys.len(), 3);
    assert_eq!(keys.pk(0), b"a");
    assert_eq!(keys.pk(1), b"b");
    assert_eq!(keys.first(1), 0, "the first `b` is input 0");
    assert_eq!(keys.unique_of(2), 1);
    assert_eq!(&keys.key(2)[..SCOPE_PREFIX_LEN], &3u64.to_be_bytes());
}

/// Stored rows interleave with batch keys, past the reseek distance too.
#[test]
fn merge_is_first_wins_and_probe_agrees_with_point_gets() {
    let (_dir, db) = db();
    let stored: Vec<Vec<u8>> = (0..200u32)
        .filter(|i| i % 3 == 0)
        .map(|i| fwd_key(0, format!("k{i:04}").as_bytes()))
        .collect();
    let txn = db.begin_write().expect("txn");
    {
        let mut fwd = txn.open_table(FWD).expect("open");
        for (n, pk) in stored.iter().enumerate() {
            fwd.insert(pk.as_slice(), n as u32 + 1_000).expect("seed");
        }
    }
    txn.commit().expect("commit");

    let batch: Vec<Vec<u8>> = (0..200u32)
        .filter(|i| i % 2 == 0 || *i > 150)
        .map(|i| format!("k{i:04}").into_bytes())
        .collect();
    let raw: Vec<&[u8]> = batch.iter().map(Vec::as_slice).collect();
    let keys = SortedKeys::new(0, raw.iter().copied());
    let txn = db.begin_write().expect("txn");
    let before = {
        let mut fwd = txn.open_table(FWD).expect("open");
        merge_insert(&mut fwd, &keys, |u| u as u32).expect("merge")
    };
    txn.commit().expect("commit");

    let txn = db.begin_read().expect("read");
    let fwd = txn.open_table(FWD).expect("open");
    let probed = probe(&fwd, &keys).expect("probe");
    for u in 0..keys.len() {
        let got = fwd.get(keys.key(u)).expect("get").map(|v| v.value());
        assert_eq!(probed[u], got, "probe of key {u}");
        let was_stored = stored.iter().any(|s| s.as_slice() == keys.key(u));
        assert_eq!(before[u].is_some(), was_stored, "key {u}");
        if !was_stored {
            assert_eq!(got, Some(u as u32), "an absent key takes its new value");
        }
    }
}

#[test]
fn a_probe_of_an_empty_table_finds_nothing() {
    let (_dir, db) = db();
    let txn = db.begin_write().expect("txn");
    txn.open_table(FWD).expect("create");
    txn.commit().expect("commit");
    let pks: [&[u8]; 2] = [b"x", b"y"];
    let keys = SortedKeys::new(1, pks.iter().copied());
    let txn = db.begin_read().expect("read");
    let fwd = txn.open_table(FWD).expect("open");
    assert_eq!(probe(&fwd, &keys).expect("probe"), vec![None, None]);
}

#[test]
fn reverse_rows_insert_in_order_and_overwrite_a_stored_key() {
    let (_dir, db) = db();
    let txn = db.begin_write().expect("txn");
    {
        let mut rev = txn.open_table(REV).expect("open");
        rev.insert(5u128, b"old".as_slice()).expect("seed");
        let rows: Vec<(u128, &[u8])> = vec![(9, b"nine"), (5, b"five"), (1, b"one"), (9, b"last")];
        insert_rev_sorted(&mut rev, rows).expect("insert");
    }
    txn.commit().expect("commit");
    let txn = db.begin_read().expect("read");
    let rev = txn.open_table(REV).expect("open");
    let get = |k: u128| rev.get(k).expect("get").map(|v| v.value().to_vec());
    assert_eq!(get(1), Some(b"one".to_vec()));
    assert_eq!(get(5), Some(b"five".to_vec()));
    assert_eq!(get(9), Some(b"last".to_vec()));
}
