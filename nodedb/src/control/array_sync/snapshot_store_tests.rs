use super::*;
use nodedb_array::sync::replica_id::ReplicaId;
use nodedb_array::sync::snapshot::CoordRange;
use nodedb_array::types::coord::value::CoordValue;

fn hlc(ms: u64) -> Hlc {
    Hlc::new(ms, 0, ReplicaId::new(1)).unwrap()
}

fn snap(array: &str, hlc_ms: u64) -> TileSnapshot {
    TileSnapshot {
        array: array.to_owned(),
        coord_range: CoordRange {
            lo: vec![CoordValue::Int64(0)],
            hi: vec![CoordValue::Int64(100)],
        },
        tile_blob: vec![0xAB; 32],
        snapshot_hlc: hlc(hlc_ms),
        schema_hlc: hlc(1),
    }
}

fn store() -> Arc<OriginSnapshotStore> {
    OriginSnapshotStore::open_in_memory().unwrap()
}

#[test]
fn put_and_get_roundtrip() {
    let s = store();
    let snapshot = snap("arr", 100);
    s.put(&snapshot).unwrap();
    assert_eq!(
        s.get("arr", hlc(100)).unwrap().tile_blob,
        snapshot.tile_blob
    );
}

#[test]
fn same_name_is_isolated_by_tenant() {
    let s = store();
    let database_id = crate::types::DatabaseId::new(1);
    let mut one = snap("same", 100);
    one.tile_blob = vec![1];
    let mut two = snap("same", 100);
    two.tile_blob = vec![2];
    s.put_in_database(database_id, 1, &one).unwrap();
    s.put_in_database(database_id, 2, &two).unwrap();
    let loaded_one = s.get_in_database(database_id, 1, "same", hlc(100)).unwrap();
    let loaded_two = s.get_in_database(database_id, 2, "same", hlc(100)).unwrap();
    assert_eq!(loaded_one.array, "same");
    assert_eq!(loaded_one.tile_blob, vec![1]);
    assert_eq!(loaded_two.tile_blob, vec![2]);
}

#[test]
fn a_replacing_put_supersedes_the_snapshot_at_the_same_key() {
    let s = store();
    let mut first = snap("arr", 100);
    first.tile_blob = vec![1];
    s.put(&first).unwrap();
    let mut second = snap("arr", 100);
    second.tile_blob = vec![2];
    s.put(&second).unwrap();
    assert_eq!(s.get("arr", hlc(100)).unwrap().tile_blob, vec![2]);
}

#[test]
fn latest_and_delete_are_scoped() {
    let s = store();
    let db_one = crate::types::DatabaseId::new(1);
    let db_two = crate::types::DatabaseId::new(2);
    s.put_in_database(db_one, 0, &snap("arr", 10)).unwrap();
    s.put_in_database(db_one, 0, &snap("arr", 30)).unwrap();
    s.put_in_database(db_two, 0, &snap("arr", 20)).unwrap();
    let removed = s
        .delete_older_than_in_database(db_one, 0, "arr", hlc(20))
        .expect("delete older than");
    assert_eq!(removed, 1, "only the snapshot below the cutoff is removed");
    assert!(s.get_in_database(db_one, 0, "arr", hlc(10)).is_none());
    assert_eq!(
        s.latest_for_array_in_database(db_one, 0, "arr")
            .unwrap()
            .snapshot_hlc,
        hlc(30)
    );
    assert_eq!(
        s.latest_for_array_in_database(db_two, 0, "arr")
            .unwrap()
            .snapshot_hlc,
        hlc(20)
    );
}

#[test]
fn wrong_array_payload_is_not_returned_for_scoped_key() {
    let s = store();
    let stored_as = "arr";
    let wrong = snap("other", 100);
    let key = snapshot_key(
        crate::types::DatabaseId::DEFAULT,
        0,
        stored_as,
        wrong.snapshot_hlc,
    )
    .unwrap();
    let value = encode_snapshot(&wrong).unwrap();
    let txn = s.db.begin_write().unwrap();
    let mut table = txn.open_table(SNAPSHOT_TABLE).unwrap();
    table.insert(key.as_slice(), value.as_slice()).unwrap();
    drop(table);
    txn.commit().unwrap();

    assert!(s.latest_for_array(stored_as).is_none());
}

#[test]
fn persists_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let db_id = crate::types::DatabaseId::new(42);
    {
        let s = OriginSnapshotStore::open(dir.path()).unwrap();
        s.put_in_database(db_id, 0, &snap("arr", 100)).unwrap();
    }
    let s = OriginSnapshotStore::open(dir.path()).unwrap();
    assert_eq!(
        s.get_in_database(db_id, 0, "arr", hlc(100))
            .unwrap()
            .snapshot_hlc,
        hlc(100)
    );
}

#[test]
fn sink_impl_targets_default() {
    let s = store();
    let snapshot = snap("arr", 200);
    SnapshotSink::write_snapshot(s.as_ref(), &snapshot).unwrap();
    assert!(s.get("arr", hlc(200)).is_some());
}
