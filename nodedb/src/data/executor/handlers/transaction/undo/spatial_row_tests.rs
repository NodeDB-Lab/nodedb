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

/// Seed row 7 at ordinal 100 with a live R-tree entry of the same start.
fn seed_indexed_row(core: &mut CoreLoop) -> (Surrogate, SpatialIndexKey, u64, BoundingBox) {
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
    (surrogate, key, entry_id, bbox)
}

#[test]
fn undo_of_unwritten_spatial_write_preserves_rtree_entry_start() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let (surrogate, key, entry_id, bbox) = seed_indexed_row(&mut core);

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

/// The delete of a second field finds the row removed and appends no version.
/// Its undo still puts the field's entry back, with the start it had.
#[test]
fn undo_of_a_delete_without_a_new_version_restores_the_entry() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let (surrogate, key, entry_id, bbox) = seed_indexed_row(&mut core);
    let row = StorageKey::for_surrogate(surrogate);
    core.sparse
        .delete(0, TID, "places", &row, 200)
        .expect("delete the row through its first field");
    let UndoEntry::SpatialRow(undo) = core
        .capture_spatial_row_undo(DatabaseId::DEFAULT, TID, "places", "geom", surrogate)
        .expect("capture undo")
    else {
        panic!("expected SpatialRow undo");
    };
    let doc_map_key = (key.0, key.1, key.2.clone(), key.3.clone(), entry_id);
    let document = core.spatial_doc_map.remove(&doc_map_key).expect("mapped");
    let rtree = core.spatial_indexes.get_mut(&key).expect("rtree");
    rtree.end_at(entry_id, &document, 300);

    core.apply_undo_spatial_row(0, *undo).expect("undo");

    let live_at = |at: i64| {
        core.spatial_indexes[&key]
            .search_at(&bbox, at)
            .iter()
            .any(|c| matches!(c, nodedb_spatial::rtree::CutCandidate::Live(id) if *id == entry_id))
    };
    assert!(!live_at(99), "the entry keeps its start");
    assert!(live_at(100));
    assert!(live_at(400));
    assert_eq!(core.spatial_indexes[&key].ended_len(), 0);
    assert_eq!(core.spatial_doc_map.get(&doc_map_key), Some(&document));
}

/// A write at the ordinal the row already has ends no history. Its undo puts
/// the entry back live from the ordinal it started at, so a cut below that
/// start still sees no geometry.
#[test]
fn a_rolled_back_spatial_write_keeps_the_start_of_the_prior_entry() {
    use nodedb_spatial::rtree::RTreeEntry;

    use crate::engine::spatial::{RTree, TreeSrid};

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let surrogate = Surrogate::new(3);
    let row = StorageKey::for_surrogate(surrogate);
    core.sparse
        .put(0, TID, "places", &row, b"before", 100)
        .expect("seed row");
    let entry_id = fnv1a_hash(row.to_string().as_bytes());
    let bbox = BoundingBox::new(1.0, 2.0, 1.0, 2.0);
    let key: SpatialIndexKey = (
        DatabaseId::DEFAULT,
        TenantId::new(TID),
        "places".to_string(),
        "geom".to_string(),
    );
    let memory = nodedb_mem::ScopedMemory::new(
        core.governor.clone(),
        key.0,
        key.1,
        nodedb_mem::EngineId::Spatial,
    );
    let mut rtree = RTree::new(memory, TreeSrid::WGS84);
    rtree.insert_at(RTreeEntry { id: entry_id, bbox }, 100);
    core.spatial_indexes.insert(key.clone(), rtree);
    core.spatial_doc_map.insert(
        (key.0, key.1, key.2.clone(), key.3.clone(), entry_id),
        "p1".to_string(),
    );

    let undo = core
        .capture_spatial_row_undo(DatabaseId::DEFAULT, TID, "places", "geom", surrogate)
        .expect("capture undo");
    let UndoEntry::SpatialRow(undo) = undo else {
        panic!("a spatial write captures a SpatialRow undo");
    };
    core.apply_undo_spatial_row(0, *undo)
        .expect("undo spatial write");

    let rtree = core.spatial_indexes.get(&key).expect("the tree stays");
    assert_eq!(rtree.get(entry_id).map(|entry| entry.bbox), Some(bbox));
    assert_eq!(rtree.live_start(entry_id), 100);
    assert!(rtree.search_at(&bbox, 99).is_empty());
}
