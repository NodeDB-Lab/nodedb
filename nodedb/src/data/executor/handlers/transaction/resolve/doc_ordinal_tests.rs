use nodedb_types::Surrogate;

use super::*;
use crate::engine::sparse::btree_versioned::VersionedPut;

const TXN: i64 = 5_000;

fn key(surrogate: u32) -> StorageKey {
    StorageKey::for_surrogate(Surrogate::new(surrogate))
}

fn put(sparse: &SparseEngine, surrogate: u32, sys_from: i64) {
    sparse
        .versioned_put(VersionedPut {
            database_id: 0,
            tenant: 1,
            coll: "c",
            doc_id: &key(surrogate),
            sys_from,
            valid_from_ms: i64::MIN,
            valid_until_ms: i64::MAX,
            body: b"v",
        })
        .expect("put version");
}

#[test]
fn a_version_takes_the_txn_ordinal_above_older_versions() {
    let dir = tempfile::tempdir().expect("tempdir");
    let sparse = SparseEngine::open(&dir.path().join("s.redb")).expect("open");
    put(&sparse, 1, 100);
    put(&sparse, 2, 9_000);
    let ordinals = DocOrdinals::new(&sparse, 0, 1, "c", TXN);
    assert_eq!(ordinals.for_row(&key(1)).expect("older"), TXN);
    assert_eq!(
        ordinals.for_row(&key(2)).expect("ahead"),
        9_001,
        "raised to sort after the earlier write"
    );
    assert_eq!(ordinals.for_row(&key(3)).expect("absent"), TXN);
}

#[test]
fn a_stored_version_at_the_txn_ordinal_raises_by_one() {
    assert_eq!(raised_above(TXN, Some(TXN)), TXN + 1);
    assert_eq!(raised_above(TXN, Some(TXN - 1)), TXN);
    assert_eq!(raised_above(TXN, None), TXN);
    assert_eq!(raised_above(TXN, Some(i64::MAX)), i64::MAX);
}
