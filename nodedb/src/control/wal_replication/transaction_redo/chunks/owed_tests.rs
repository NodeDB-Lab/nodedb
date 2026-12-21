use super::super::store::tests::wal;
use super::super::store::{RedoChunkLimits, RedoChunkStore};
use super::*;

fn limits() -> RedoChunkLimits {
    RedoChunkLimits {
        max_entry_bytes: 64 * 1024,
        max_open_bytes: 1 << 20,
        max_wal_floor_lag_bytes: 0,
    }
}

#[test]
fn an_owed_group_survives_a_restart_until_its_snapshot_installs() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog");
    let store = RedoChunkStore::new(wal(&dir), limits());

    store
        .record_owed(&catalog, &BTreeSet::from([3, 8]))
        .expect("record");
    assert!(store.owes_snapshot(3));
    assert!(!store.owes_snapshot(4));

    let restarted_dir = tempfile::tempdir().expect("tempdir");
    let restarted = RedoChunkStore::new(wal(&restarted_dir), limits());
    restarted.load_owed(catalog.load_redo_snapshot_owed().expect("load"));
    assert_eq!(restarted.owed_groups(), vec![3, 8]);

    restarted.settle_owed(&catalog, 3).expect("settle");
    restarted
        .settle_owed(&catalog, 4)
        .expect("settle a group never owed");
    assert_eq!(restarted.owed_groups(), vec![8]);
    assert_eq!(catalog.load_redo_snapshot_owed().expect("load"), vec![8]);
}
