use nodedb_types::BoundingBox;

use super::super::format::{
    SPATIAL_CKPT_FORMAT_VERSION, SpatialCheckpointManifest, test_manifest_bytes,
};
use super::super::paths::{SPATIAL_CKPT_MANIFEST, spatial_ckpt_key};
use super::super::test_support::open_core_at;
use super::*;
use crate::data::executor::checkpoint_key::{write_keyed_checkpoint, write_keyed_checkpoint_as};
use crate::engine::spatial::RTreeEntry;

/// Publish the files `write_files` writes into generation 0 and swing the manifest, so the
/// load path sees exactly what a real flush would have made reachable.
fn publish(ckpt_dir: &std::path::Path, write_files: impl FnOnce(&std::path::Path)) {
    let gen_dir = spatial_ckpt_gen_dir(ckpt_dir, 0);
    std::fs::create_dir_all(&gen_dir).expect("create gen dir");
    write_files(&gen_dir);
    let bytes = test_manifest_bytes(0);
    nodedb_wal::segment::write_checkpoint_framed(ckpt_dir, SPATIAL_CKPT_MANIFEST, &bytes)
        .expect("write manifest");
}

fn one_entry_rtree_bytes() -> Vec<u8> {
    let memory = nodedb_mem::ScopedMemory::new(
        crate::data::executor::core_loop::test_governor(),
        DatabaseId::new(0),
        TenantId::new(7),
        nodedb_mem::EngineId::Spatial,
    );
    let rtree = RTree::bulk_load(
        vec![RTreeEntry {
            id: 1,
            bbox: BoundingBox::new(0.0, 0.0, 1.0, 1.0),
        }],
        memory,
        crate::engine::spatial::TreeSrid::WGS84,
    );
    rtree.checkpoint_to_bytes(None).expect("encode R-tree")
}

/// An absent checkpoint directory is not corruption — a fresh data
/// directory must load cleanly with nothing restored.
#[test]
fn absent_dir_is_ok() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = open_core_at(dir.path());
    core.load_spatial_checkpoints()
        .expect("an absent checkpoint dir must not be treated as corruption");
    assert!(core.spatial_indexes.is_empty());
}

/// A `.ckpt` file that exists but is not valid checkpoint framing must fail
/// the load, not be treated as absent: for a document-collection index this
/// file is the only surviving copy of that row's geometry entry once the WAL
/// below its LSN is truncated.
#[test]
fn corrupt_ckpt_frame_fails_the_load() {
    let dir = tempfile::tempdir().expect("tempdir");
    let core = open_core_at(dir.path());
    let ckpt_dir = spatial_ckpt_dir(&core.data_dir, core.core_id);
    let name = spatial_ckpt_key(0, 7, "pts", "geom").file_name();
    publish(&ckpt_dir, |gen_dir| {
        std::fs::write(gen_dir.join(name), b"not a valid checkpoint frame")
            .expect("write garbage checkpoint");
    });
    drop(core);

    let mut restored = open_core_at(dir.path());
    restored
        .load_spatial_checkpoints()
        .expect_err("a corrupt R-tree checkpoint frame must fail the load, not skip it");
}

/// A `.ckpt` holding a key other than the one its name is for is refused,
/// naming the stored key.
#[test]
fn misnamed_checkpoint_fails_the_load() {
    let dir = tempfile::tempdir().expect("tempdir");
    let core = open_core_at(dir.path());
    let ckpt_dir = spatial_ckpt_dir(&core.data_dir, core.core_id);
    publish(&ckpt_dir, |gen_dir| {
        let written = write_keyed_checkpoint(
            gen_dir,
            &spatial_ckpt_key(0, 7, "pts", "geom"),
            &one_entry_rtree_bytes(),
        )
        .expect("publish checkpoint");
        let other = spatial_ckpt_key(0, 7, "other", "geom").file_name();
        std::fs::rename(written, gen_dir.join(other)).expect("rename");
    });
    drop(core);

    let mut restored = open_core_at(dir.path());
    let err = restored
        .load_spatial_checkpoints()
        .expect_err("a misnamed checkpoint must fail the load, not skip it");
    assert!(err.to_string().contains("pts"), "{err}");
}

/// A doc_map holding another index's key is refused: pairing it would give
/// this R-tree's entries another index's document ids.
#[test]
fn docmap_with_another_key_fails_the_load() {
    let dir = tempfile::tempdir().expect("tempdir");
    let core = open_core_at(dir.path());
    let ckpt_dir = spatial_ckpt_dir(&core.data_dir, core.core_id);
    let key = spatial_ckpt_key(0, 7, "pts", "geom");
    publish(&ckpt_dir, |gen_dir| {
        write_keyed_checkpoint(gen_dir, &key, &one_entry_rtree_bytes())
            .expect("publish checkpoint");
        let map_bytes = zerompk::to_msgpack_vec(&Vec::<(u64, String)>::new()).expect("encode");
        let other = spatial_ckpt_key(0, 7, "other", "geom");
        let written = write_keyed_checkpoint_as(gen_dir, &other, "docmap", &map_bytes)
            .expect("publish docmap");
        std::fs::rename(written, gen_dir.join(format!("{}.docmap", key.file_stem())))
            .expect("rename");
    });
    drop(core);

    let mut restored = open_core_at(dir.path());
    restored
        .load_spatial_checkpoints()
        .expect_err("a docmap holding another key must fail the load");
}

/// A valid R-tree whose companion `.docmap` is missing is an inconsistent
/// generation: the write path always publishes both, so a missing one means
/// the R-tree's entries would resolve to no document.
#[test]
fn missing_docmap_fails_the_load() {
    let dir = tempfile::tempdir().expect("tempdir");
    let core = open_core_at(dir.path());
    let ckpt_dir = spatial_ckpt_dir(&core.data_dir, core.core_id);
    let key = spatial_ckpt_key(0, 7, "pts", "geom");
    publish(&ckpt_dir, |gen_dir| {
        write_keyed_checkpoint(gen_dir, &key, &one_entry_rtree_bytes())
            .expect("publish checkpoint");
        // Deliberately do NOT write the `.docmap` companion.
    });
    drop(core);

    let mut restored = open_core_at(dir.path());
    restored
        .load_spatial_checkpoints()
        .expect_err("a missing docmap companion must fail the load, not skip it");
}

/// A `.docmap` that exists but does not decode must fail the load for the
/// same reason a missing one does.
#[test]
fn corrupt_docmap_fails_the_load() {
    let dir = tempfile::tempdir().expect("tempdir");
    let core = open_core_at(dir.path());
    let ckpt_dir = spatial_ckpt_dir(&core.data_dir, core.core_id);
    let key = spatial_ckpt_key(0, 7, "pts", "geom");
    publish(&ckpt_dir, |gen_dir| {
        write_keyed_checkpoint(gen_dir, &key, &one_entry_rtree_bytes())
            .expect("publish checkpoint");
        // Frame is valid, but the payload is not MessagePack.
        write_keyed_checkpoint_as(gen_dir, &key, "docmap", b"not msgpack")
            .expect("publish garbage docmap");
    });
    drop(core);

    let mut restored = open_core_at(dir.path());
    restored
        .load_spatial_checkpoints()
        .expect_err("an undecodable docmap must fail the load, not skip it");
}

/// A manifest that exists but is corrupt must fail the load, not be treated
/// as absent.
#[test]
fn corrupt_manifest_fails_the_load() {
    let dir = tempfile::tempdir().expect("tempdir");
    let core = open_core_at(dir.path());
    let ckpt_dir = spatial_ckpt_dir(&core.data_dir, core.core_id);
    std::fs::create_dir_all(&ckpt_dir).expect("create ckpt dir");
    std::fs::write(ckpt_dir.join(SPATIAL_CKPT_MANIFEST), b"not a frame")
        .expect("write garbage manifest");
    drop(core);

    let mut restored = open_core_at(dir.path());
    restored
        .load_spatial_checkpoints()
        .expect_err("a corrupt manifest must fail the load, not silently skip it");
}

/// A manifest from a future format must be refused rather than misparsed.
#[test]
fn unknown_manifest_version_is_rejected() {
    let dir = tempfile::tempdir().expect("tempdir");
    let core = open_core_at(dir.path());
    let ckpt_dir = spatial_ckpt_dir(&core.data_dir, core.core_id);
    std::fs::create_dir_all(&ckpt_dir).expect("create ckpt dir");
    let bytes = zerompk::to_msgpack_vec(&SpatialCheckpointManifest {
        format_version: SPATIAL_CKPT_FORMAT_VERSION + 1,
        generation: 0,
        durable_through_lsn: 5,
    })
    .expect("encode");
    nodedb_wal::segment::write_checkpoint_framed(&ckpt_dir, SPATIAL_CKPT_MANIFEST, &bytes)
        .expect("write");
    drop(core);

    let mut restored = open_core_at(dir.path());
    restored
        .load_spatial_checkpoints()
        .expect_err("a manifest this build cannot read must fail the load");
}

/// The happy path end to end, on a 255-byte collection with a 200-byte
/// field: a published pair restores both the index and the
/// entry-id-to-document-id mapping.
#[test]
fn valid_checkpoint_and_docmap_round_trip() {
    let dir = tempfile::tempdir().expect("tempdir");
    let core = open_core_at(dir.path());
    let ckpt_dir = spatial_ckpt_dir(&core.data_dir, core.core_id);
    let db = DatabaseId::new(0);
    let tid = TenantId::new(7);
    let coll = "p".repeat(255);
    let field = "g".repeat(200);
    let ckpt_key = spatial_ckpt_key(0, 7, &coll, &field);
    publish(&ckpt_dir, |gen_dir| {
        write_keyed_checkpoint(gen_dir, &ckpt_key, &one_entry_rtree_bytes())
            .expect("publish checkpoint");

        let doc_entries: Vec<(u64, String)> = vec![(1, "doc-1".to_string())];
        let map_bytes = zerompk::to_msgpack_vec(&doc_entries).expect("encode docmap");
        write_keyed_checkpoint_as(gen_dir, &ckpt_key, "docmap", &map_bytes)
            .expect("publish docmap");
    });
    drop(core);

    let mut restored = open_core_at(dir.path());
    restored
        .load_spatial_checkpoints()
        .expect("a valid checkpoint and docmap must load cleanly");

    let key = (db, tid, coll.clone(), field.clone());
    assert_eq!(restored.spatial_indexes.get(&key).map(|r| r.len()), Some(1));
    assert_eq!(
        restored
            .spatial_doc_map
            .get(&(db, tid, coll, field, 1))
            .map(String::as_str),
        Some("doc-1")
    );
}
