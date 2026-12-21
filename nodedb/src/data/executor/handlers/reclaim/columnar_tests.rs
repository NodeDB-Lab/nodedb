use super::*;
use crate::data::executor::checkpoint_key::{CheckpointKey, write_keyed_checkpoint};
use crate::data::executor::columnar_checkpoint::{columnar_ckpt_dir, test_manifest_bytes};
use tempfile::TempDir;

/// Publish a live generation under `core_id` holding `files`, through the
/// same manifest the load path reads. Returns each file's path.
fn publish(
    data_dir: &Path,
    core_id: usize,
    generation: u64,
    files: &[(CheckpointKey, &[u8])],
) -> Vec<std::path::PathBuf> {
    let ckpt_dir = columnar_ckpt_dir(data_dir, core_id);
    let gen_dir = columnar_ckpt_gen_dir(&ckpt_dir, generation);
    std::fs::create_dir_all(&gen_dir).expect("mkdir");
    let paths = files
        .iter()
        .map(|(key, bytes)| write_keyed_checkpoint(&gen_dir, key, bytes).expect("write"))
        .collect();
    nodedb_wal::segment::write_checkpoint_framed(
        &ckpt_dir,
        "MANIFEST",
        &test_manifest_bytes(generation),
    )
    .expect("manifest");
    paths
}

/// The dropped collection's file goes from every core's live generation;
/// another collection's file stays.
#[test]
fn unlinks_the_collection_across_cores() {
    let tmp = TempDir::new().expect("tempdir");
    let base = tmp.path();
    let dropped = columnar_ckpt_key(0, 1, "places");
    let kept = columnar_ckpt_key(0, 1, "places_archive");
    let core0 = publish(base, 0, 3, &[(dropped.clone(), b"x"), (kept, b"keep")]);
    let core1 = publish(base, 1, 0, &[(dropped, b"yy")]);
    let expected = std::fs::metadata(&core0[0]).expect("meta").len()
        + std::fs::metadata(&core1[0]).expect("meta").len();

    let stats = reclaim_columnar_checkpoints(base, 0, 1, "places").expect("reclaim");
    assert_eq!(stats.files_unlinked, 2);
    assert_eq!(stats.bytes_freed, expected);
    assert!(!core0[0].exists());
    assert!(!core1[0].exists());
    assert!(
        core0[1].exists(),
        "a collection whose name extends the dropped one survives"
    );
}

/// Another database's or tenant's same-name collection survives.
#[test]
fn leaves_other_scopes_alone() {
    let tmp = TempDir::new().expect("tempdir");
    let base = tmp.path();
    let paths = publish(
        base,
        0,
        1,
        &[
            (columnar_ckpt_key(1024, 1, "places"), b"a"),
            (columnar_ckpt_key(0, 2, "places"), b"b"),
        ],
    );

    let stats = reclaim_columnar_checkpoints(base, 0, 1, "places").expect("reclaim");
    assert_eq!(stats.files_unlinked, 0);
    assert!(paths.iter().all(|p| p.exists()));
}

#[test]
fn long_collection_name_is_reclaimed() {
    let tmp = TempDir::new().expect("tempdir");
    let coll = "c".repeat(255);
    let paths = publish(tmp.path(), 0, 0, &[(columnar_ckpt_key(0, 1, &coll), b"x")]);
    let stats = reclaim_columnar_checkpoints(tmp.path(), 0, 1, &coll).expect("reclaim");
    assert_eq!(stats.files_unlinked, 1);
    assert!(!paths[0].exists());
}

/// A missing root, or a core with no manifest, has nothing to reclaim.
#[test]
fn absent_root_or_manifest_is_a_no_op() {
    let tmp = TempDir::new().expect("tempdir");
    let base = tmp.path();
    assert_eq!(
        reclaim_columnar_checkpoints(base, 0, 1, "places")
            .expect("absent root")
            .files_unlinked,
        0
    );
    std::fs::create_dir_all(columnar_ckpt_dir(base, 0)).expect("mkdir");
    assert_eq!(
        reclaim_columnar_checkpoints(base, 0, 1, "places")
            .expect("absent manifest")
            .files_unlinked,
        0
    );
}

/// A corrupt manifest is an error, never a silent skip.
#[test]
fn corrupt_manifest_fails_closed() {
    let tmp = TempDir::new().expect("tempdir");
    let base = tmp.path();
    let ckpt_dir = columnar_ckpt_dir(base, 0);
    std::fs::create_dir_all(&ckpt_dir).expect("mkdir");
    std::fs::write(ckpt_dir.join("MANIFEST"), b"not a manifest").expect("write");
    let error = reclaim_columnar_checkpoints(base, 0, 1, "places")
        .expect_err("a corrupt manifest must fail the reclaim");
    assert!(matches!(
        error,
        ReclaimError::Manifest {
            engine: "columnar",
            ..
        }
    ));
}
