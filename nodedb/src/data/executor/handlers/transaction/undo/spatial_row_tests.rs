use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;

const TID: u64 = 1;

/// A rolled-back geometry write removes the row version it appended:
/// the row reads as before at every system time.
#[test]
fn a_rolled_back_spatial_write_leaves_no_history() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let surrogate = Surrogate::new(3);
    let row = StorageKey::for_surrogate(surrogate);
    core.sparse
        .put(0, TID, "places", &row, b"before", 100)
        .expect("seed row");

    let undo = core
        .capture_spatial_row_undo(DatabaseId::DEFAULT, TID, "places", "geom", surrogate)
        .expect("capture undo");
    let UndoEntry::SpatialRow(undo) = undo else {
        panic!("a spatial write captures a SpatialRow undo");
    };
    core.sparse
        .put(0, TID, "places", &row, b"after", 200)
        .expect("write row");
    core.apply_undo_spatial_row(0, *undo)
        .expect("undo spatial write");

    assert_eq!(
        core.sparse.get(0, TID, "places", &row).unwrap(),
        Some(b"before".to_vec())
    );
    assert_eq!(
        core.sparse
            .versioned_latest_sys_from(0, TID, "places", &row)
            .unwrap(),
        Some(100),
        "the rolled-back version leaves no history"
    );
}
