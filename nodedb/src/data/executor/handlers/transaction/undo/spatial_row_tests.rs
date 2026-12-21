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

#[test]
fn undo_of_unwritten_spatial_write_preserves_rtree_entry_start() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let surrogate = Surrogate::new(7);
    let row = StorageKey::for_surrogate(surrogate);
    core.sparse
        .put(0, TID, "places", &row, b"before", 100)
        .expect("seed row");
    let key: SpatialIndexKey = (
        DatabaseId::DEFAULT,
        TenantId::new(TID),
        "places".to_string(),
        "geom".to_string(),
    );
    let entry_id = fnv1a_hash(row.to_string().as_bytes());
    let bbox = BoundingBox::new(3.0, 1.0, 4.0, 2.0);
    let memory = nodedb_mem::ScopedMemory::new(
        core.governor.clone(),
        key.0,
        key.1,
        nodedb_mem::EngineId::Spatial,
    );
    let mut rtree =
        crate::engine::spatial::RTree::new(memory, crate::engine::spatial::TreeSrid::WGS84);
    rtree.insert_at(
        nodedb_spatial::rtree::RTreeEntry { id: entry_id, bbox },
        100,
    );
    core.spatial_indexes.insert(key.clone(), rtree);
    core.spatial_doc_map.insert(
        (key.0, key.1, key.2.clone(), key.3.clone(), entry_id),
        row.to_string(),
    );

    let UndoEntry::SpatialRow(undo) = core
        .capture_spatial_row_undo(DatabaseId::DEFAULT, TID, "places", "geom", surrogate)
        .expect("capture undo")
    else {
        panic!("expected SpatialRow undo");
    };
    core.apply_undo_spatial_row(0, *undo).expect("undo");

    let rtree = core.spatial_indexes.get(&key).expect("rtree");
    assert!(
        !rtree.search_at(&bbox, 99).iter().any(|c| matches!(
            c,
            nodedb_spatial::rtree::CutCandidate::Live(id) if *id == entry_id
        )),
        "entry must not become visible before its original start"
    );
    assert!(
        rtree.search_at(&bbox, 100).iter().any(|c| matches!(
            c,
            nodedb_spatial::rtree::CutCandidate::Live(id) if *id == entry_id
        )),
        "entry must remain visible at its original start"
    );
}
