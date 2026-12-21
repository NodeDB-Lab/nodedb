use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use nodedb_types::Surrogate;

const TID: u64 = 1;
const COLL: &str = "rows";

fn key(n: u32) -> StorageKey {
    StorageKey::for_surrogate(Surrogate::new(n))
}

fn rows() -> WrittenRows<'static> {
    WrittenRows {
        entry_index: 0,
        database_id: 0,
        tid: TID,
        collection: COLL,
    }
}

fn as_of(core: &CoreLoop, k: &StorageKey, sys: i64) -> Option<Vec<u8>> {
    core.sparse
        .versioned_get_as_of(0, TID, COLL, k, Some(sys), None)
        .expect("read as of")
}

#[test]
fn a_rolled_back_overwrite_leaves_no_history() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let k = key(7);
    core.sparse.put(0, TID, COLL, &k, b"old", 100).expect("put");
    let floor = core.row_version_floor(0, TID, COLL, k).expect("floor");
    assert_eq!(floor.floor, Some(100));
    core.sparse.put(0, TID, COLL, &k, b"new", 200).expect("put");

    core.remove_written_row_versions(rows(), &[floor])
        .expect("undo");

    assert_eq!(
        core.sparse.get(0, TID, COLL, &k).unwrap(),
        Some(b"old".to_vec())
    );
    assert_eq!(as_of(&core, &k, 250), Some(b"old".to_vec()));
    assert_eq!(
        core.sparse
            .versioned_latest_sys_from(0, TID, COLL, &k)
            .unwrap(),
        Some(100),
        "no version stamped at or after the rolled-back write"
    );
}

#[test]
fn a_rolled_back_insert_and_delete_remove_their_versions() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let (fresh, gone) = (key(1), key(2));
    core.sparse
        .put(0, TID, COLL, &gone, b"kept", 100)
        .expect("put");
    let floors = [
        core.row_version_floor(0, TID, COLL, fresh).expect("floor"),
        core.row_version_floor(0, TID, COLL, gone).expect("floor"),
    ];
    core.sparse
        .put(0, TID, COLL, &fresh, b"x", 300)
        .expect("put");
    core.sparse
        .delete(0, TID, COLL, &gone, 300)
        .expect("delete");

    core.remove_written_row_versions(rows(), &floors)
        .expect("undo");

    assert_eq!(core.sparse.get(0, TID, COLL, &fresh).unwrap(), None);
    assert_eq!(
        core.sparse
            .versioned_latest_sys_from(0, TID, COLL, &fresh)
            .unwrap(),
        None,
        "the inserted row leaves no version"
    );
    assert_eq!(
        core.sparse.get(0, TID, COLL, &gone).unwrap(),
        Some(b"kept".to_vec())
    );
    assert_eq!(as_of(&core, &gone, 400), Some(b"kept".to_vec()));
}

#[test]
fn a_row_the_write_did_not_touch_is_left_alone() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let k = key(3);
    core.sparse.put(0, TID, COLL, &k, b"v", 100).expect("put");
    let floor = core.row_version_floor(0, TID, COLL, k).expect("floor");
    core.remove_written_row_versions(rows(), &[floor])
        .expect("undo");
    assert_eq!(
        core.sparse.get(0, TID, COLL, &k).unwrap(),
        Some(b"v".to_vec())
    );
}

#[test]
fn two_versions_above_the_floor_are_a_mismatch() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let k = key(4);
    let floor = core.row_version_floor(0, TID, COLL, k).expect("floor");
    core.sparse.put(0, TID, COLL, &k, b"a", 100).expect("put");
    core.sparse.put(0, TID, COLL, &k, b"b", 200).expect("put");
    assert!(core.remove_written_row_versions(rows(), &[floor]).is_err());
}
