use super::*;
use crate::data::executor::checkpoint_key::write_keyed_checkpoint;
use crate::data::executor::sparse_vector_checkpoint::{
    sparse_vector_ckpt_dir, sparse_vector_ckpt_key,
};
use tempfile::TempDir;

/// Publish a live generation under `core_id` holding one file per key,
/// through the same manifest the load path reads. Returns each file's path.
fn publish(
    data_dir: &Path,
    core_id: usize,
    generation: u64,
    keys: &[CheckpointKey],
) -> Vec<std::path::PathBuf> {
    let ckpt_dir = sparse_vector_ckpt_dir(data_dir, core_id);
    let gen_dir = sparse_vector_ckpt_gen_dir(&ckpt_dir, generation);
    std::fs::create_dir_all(&gen_dir).expect("mkdir");
    let paths = keys
        .iter()
        .map(|key| write_keyed_checkpoint(&gen_dir, key, b"x").expect("write"))
        .collect();
    let manifest = crate::data::executor::sparse_vector_checkpoint::test_manifest_bytes(generation);
    nodedb_wal::segment::write_checkpoint_framed(&ckpt_dir, "MANIFEST", &manifest)
        .expect("manifest");
    paths
}

fn key(db: u64, tid: u64, coll: &str, field: &str) -> CheckpointKey {
    sparse_vector_ckpt_key(db, tid, coll, field)
}

/// Reclaim must reach files under EVERY core's live generation — the dropped
/// collection could have been routed to any core, and a file left behind
/// restores a dropped collection's index on the next boot.
#[test]
fn unlinks_the_collections_files_across_cores() {
    let tmp = TempDir::new().expect("tempdir");
    let core0 = publish(
        tmp.path(),
        0,
        3,
        &[
            key(0, 1, "docs", "title"),
            key(0, 1, "docs", "body"),
            // Keep: different collection.
            key(0, 1, "posts", "title"),
        ],
    );
    let core1 = publish(
        tmp.path(),
        1,
        0,
        &[
            key(0, 1, "docs", "title"),
            // Keep: different tenant.
            key(0, 2, "docs", "title"),
            // Keep: different database.
            key(1, 1, "docs", "title"),
        ],
    );

    let stats = reclaim_sparse_vector_checkpoints(tmp.path(), 0, 1, "docs").expect("reclaim");
    assert_eq!(
        stats.files_unlinked, 3,
        "both of core 0's files and core 1's one file must be unlinked"
    );
    assert!(!core0[0].exists() && !core0[1].exists());
    assert!(core0[2].exists());
    assert!(!core1[0].exists());
    assert!(core1[1].exists() && core1[2].exists());
}

/// A collection whose name merely starts with the target's bytes must
/// survive — the stored key is compared whole.
#[test]
fn does_not_unlink_a_longer_collection_name() {
    let tmp = TempDir::new().expect("tempdir");
    let paths = publish(tmp.path(), 0, 0, &[key(0, 1, "docs_archive", "title")]);

    let stats = reclaim_sparse_vector_checkpoints(tmp.path(), 0, 1, "docs").expect("reclaim");
    assert_eq!(stats.files_unlinked, 0);
    assert!(paths[0].exists());
}

/// A 255-byte collection with a 200-byte field reclaims by stored key.
#[test]
fn long_names_are_reclaimed() {
    let tmp = TempDir::new().expect("tempdir");
    let coll = "c".repeat(255);
    let paths = publish(tmp.path(), 0, 0, &[key(0, 1, &coll, &"f".repeat(200))]);
    let stats = reclaim_sparse_vector_checkpoints(tmp.path(), 0, 1, &coll).expect("reclaim");
    assert_eq!(stats.files_unlinked, 1);
    assert!(!paths[0].exists());
}

#[test]
fn corrupt_manifest_is_returned_to_lifecycle_barrier() {
    let tmp = TempDir::new().expect("tempdir");
    let core_dir = sparse_vector_ckpt_dir(tmp.path(), 0);
    std::fs::create_dir_all(&core_dir).expect("mkdir");
    std::fs::write(core_dir.join("MANIFEST"), b"not-a-manifest").expect("manifest");

    let error = reclaim_sparse_vector_checkpoints(tmp.path(), 0, 1, "docs").expect_err("must fail");
    assert!(error.to_string().contains("manifest"));
}

/// Files under a SUPERSEDED generation are already unreachable: the manifest
/// alone decides what a boot restores, so reclaim leaves them to the write
/// path's own cleanup rather than walking directories nothing can read.
#[test]
fn ignores_superseded_generations() {
    let tmp = TempDir::new().expect("tempdir");
    publish(tmp.path(), 0, 1, &[key(0, 1, "docs", "title")]);
    let stale = sparse_vector_ckpt_gen_dir(&sparse_vector_ckpt_dir(tmp.path(), 0), 0);
    std::fs::create_dir_all(&stale).expect("mkdir");
    let old = write_keyed_checkpoint(&stale, &key(0, 1, "docs", "title"), b"old").expect("write");

    let stats = reclaim_sparse_vector_checkpoints(tmp.path(), 0, 1, "docs").expect("reclaim");
    assert_eq!(stats.files_unlinked, 1, "only the live generation's file");
    assert!(old.exists());
}

/// No checkpoint root at all is the common case (no sparse-vector index ever
/// flushed) and must be a silent no-op, not an error.
#[test]
fn absent_root_is_a_noop() {
    let tmp = TempDir::new().expect("tempdir");
    let stats = reclaim_sparse_vector_checkpoints(tmp.path(), 0, 1, "docs").expect("reclaim");
    assert_eq!(stats.files_unlinked, 0);
}
