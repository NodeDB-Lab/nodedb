use nodedb_types::{BoundingBox, DatabaseId};

use super::super::test_support::open_core_at;
use super::*;
use crate::engine::spatial::{RTree, RTreeEntry};
use crate::types::TenantId;

fn key() -> (DatabaseId, TenantId, String, String) {
    (
        DatabaseId::DEFAULT,
        TenantId::new(7),
        "places".to_string(),
        "geom".to_string(),
    )
}

fn test_rtree_memory(db: DatabaseId, tid: TenantId) -> nodedb_mem::ScopedMemory {
    nodedb_mem::ScopedMemory::new(
        crate::data::executor::core_loop::test_governor(),
        db,
        tid,
        nodedb_mem::EngineId::Spatial,
    )
}

fn seed_one_entry(core: &mut CoreLoop) {
    let (db, tid, coll, field) = key();
    let mut rtree = RTree::new(
        test_rtree_memory(db, tid),
        crate::engine::spatial::TreeSrid::WGS84,
    );
    rtree.insert(RTreeEntry {
        id: 1,
        bbox: BoundingBox::new(0.0, 0.0, 1.0, 1.0),
    });
    core.spatial_indexes.insert(key(), rtree);
    core.spatial_doc_map
        .insert((db, tid, coll, field, 1), "doc-1".to_string());
}

/// An R-tree and its doc_map are published as ONE unit. The proof that the
/// commit point is the manifest and not either file: a generation directory
/// holding both halves is invisible until the manifest names it, and once it
/// does, both halves restore together.
#[test]
fn rtree_and_docmap_are_published_as_one_generation() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = open_core_at(dir.path());
    seed_one_entry(&mut core);

    let outcome = core
        .checkpoint_spatial_indexes()
        .expect("flush must publish");
    assert_eq!(
        outcome.files_written, 2,
        "the R-tree and its doc_map are both written, always as a pair"
    );

    let ckpt_dir = spatial_ckpt_dir(&core.data_dir, core.core_id);
    let gen_dir = spatial_ckpt_gen_dir(&ckpt_dir, 0);
    let stem = spatial_ckpt_key(DatabaseId::DEFAULT.as_u64(), 7, "places", "geom").file_stem();
    assert!(gen_dir.join(format!("{stem}.ckpt")).exists());
    assert!(
        gen_dir.join(format!("{stem}.docmap")).exists(),
        "the doc_map must live in the SAME generation as its R-tree"
    );
    drop(core);

    let mut restored = open_core_at(dir.path());
    restored
        .load_spatial_checkpoints()
        .expect("a published generation must load");
    assert_eq!(
        restored.spatial_indexes.get(&key()).map(|r| r.len()),
        Some(1)
    );
    let (db, tid, coll, field) = key();
    assert_eq!(
        restored
            .spatial_doc_map
            .get(&(db, tid, coll, field, 1))
            .map(String::as_str),
        Some("doc-1"),
        "the identity half must restore with the geometry half"
    );
}

/// An index that has disappeared from the map — dropped, or evicted with
/// its collection — must not restore the previous generation's geometry.
/// The flush still reports its floor, so the WAL records that built
/// those entries are already deletable; leaving the old file reachable
/// would resurrect geometry for rows that no longer exist.
#[test]
fn dropped_index_does_not_resurrect_the_previous_generation() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = open_core_at(dir.path());
    seed_one_entry(&mut core);
    core.checkpoint_spatial_indexes()
        .expect("first flush must publish");

    core.spatial_indexes.remove(&key());
    let (db, tid, coll, field) = key();
    core.spatial_doc_map.remove(&(db, tid, coll, field, 1));
    core.checkpoint_spatial_indexes()
        .expect("second flush must publish");
    drop(core);

    let mut restored = open_core_at(dir.path());
    restored
        .load_spatial_checkpoints()
        .expect("load must succeed");
    assert!(
        restored.spatial_indexes.is_empty(),
        "an index absent from the published generation must not restore"
    );
}

/// A doc_map is written even when it holds no entries, so an R-tree can
/// never be published without its companion — the state the load path
/// treats as corruption must be unreachable from the write path.
#[test]
fn empty_docmap_is_still_written_beside_its_rtree() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = open_core_at(dir.path());
    // Geometry with no doc_map entries at all: the shape a columnar-family
    // index takes before any document row maps into it.
    let (db, tid, _, _) = key();
    let mut rtree = RTree::new(
        test_rtree_memory(db, tid),
        crate::engine::spatial::TreeSrid::WGS84,
    );
    rtree.insert(RTreeEntry {
        id: 1,
        bbox: BoundingBox::new(0.0, 0.0, 1.0, 1.0),
    });
    core.spatial_indexes.insert(key(), rtree);

    core.checkpoint_spatial_indexes()
        .expect("flush must publish");
    drop(core);

    let mut restored = open_core_at(dir.path());
    restored
        .load_spatial_checkpoints()
        .expect("an R-tree with an empty doc_map must still load");
    assert_eq!(
        restored.spatial_indexes.get(&key()).map(|r| r.len()),
        Some(1)
    );
}

/// A 255-byte collection with a 200-byte field checkpoints both halves of
/// its pair under short names and restores them under the full key.
#[test]
fn long_collection_and_field_names_checkpoint_and_restore() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = open_core_at(dir.path());
    let (db, tid) = (DatabaseId::DEFAULT, TenantId::new(7));
    let key = (db, tid, "p".repeat(255), "g".repeat(200));
    let mut rtree = RTree::new(
        test_rtree_memory(db, tid),
        crate::engine::spatial::TreeSrid::WGS84,
    );
    rtree.insert(RTreeEntry {
        id: 1,
        bbox: BoundingBox::new(0.0, 0.0, 1.0, 1.0),
    });
    core.spatial_indexes.insert(key.clone(), rtree);
    core.spatial_doc_map.insert(
        (db, tid, key.2.clone(), key.3.clone(), 1),
        "doc-1".to_string(),
    );

    let outcome = core
        .checkpoint_spatial_indexes()
        .expect("a long-named index must publish");
    assert_eq!(outcome.files_written, 2);
    drop(core);

    let mut restored = open_core_at(dir.path());
    restored
        .load_spatial_checkpoints()
        .expect("load must succeed");
    assert_eq!(restored.spatial_indexes.get(&key).map(|r| r.len()), Some(1));
    assert_eq!(
        restored
            .spatial_doc_map
            .get(&(db, tid, key.2.clone(), key.3.clone(), 1))
            .map(String::as_str),
        Some("doc-1")
    );
}
