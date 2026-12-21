use super::super::format::test_manifest_bytes;
use super::super::paths::{CRDT_CKPT_MANIFEST, crdt_ckpt_key};
use super::super::test_support::open_core_at;
use super::*;

/// Publish `write_files`' output as generation 0 and swing the manifest.
fn publish(ckpt_dir: &std::path::Path, write_files: impl FnOnce(&std::path::Path)) {
    let gen_dir = crdt_ckpt_gen_dir(ckpt_dir, 0);
    std::fs::create_dir_all(&gen_dir).expect("create gen dir");
    write_files(&gen_dir);
    let bytes = test_manifest_bytes(0);
    nodedb_wal::segment::write_checkpoint_framed(ckpt_dir, CRDT_CKPT_MANIFEST, &bytes)
        .expect("write manifest");
}

/// An absent checkpoint directory is not corruption — a fresh data
/// directory must load cleanly with nothing restored.
#[test]
fn absent_dir_is_ok() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = open_core_at(dir.path());
    core.load_crdt_checkpoints()
        .expect("an absent checkpoint dir must not be treated as corruption");
}

/// A keyed file whose bytes are not a real Loro snapshot
/// must fail the load: once the WAL below this generation's LSN is
/// truncated, the checkpoint is the only durable copy of the CRDT state.
#[test]
fn corrupt_crdt_checkpoint_fails_the_load() {
    let dir = tempfile::tempdir().expect("tempdir");
    let core = open_core_at(dir.path());
    let ckpt_dir = crdt_ckpt_dir(&core.data_dir, core.core_id);
    publish(&ckpt_dir, |gen_dir| {
        crate::data::executor::checkpoint_key::write_keyed_checkpoint(
            gen_dir,
            &crdt_ckpt_key(3, 7, "orders"),
            b"not a valid Loro snapshot",
        )
        .expect("write garbage checkpoint");
    });
    drop(core);

    let mut restored = open_core_at(dir.path());
    restored
        .load_crdt_checkpoints()
        .expect_err("a corrupt CRDT checkpoint must fail the load, not silently skip it");
}

/// A `.ckpt` inside the live generation that holds a key other than the
/// one its name is for is refused: the file was renamed or copied under
/// another collection's name.
#[test]
fn misnamed_checkpoint_fails_the_load() {
    let dir = tempfile::tempdir().expect("tempdir");
    let core = open_core_at(dir.path());
    let ckpt_dir = crdt_ckpt_dir(&core.data_dir, core.core_id);
    publish(&ckpt_dir, |gen_dir| {
        let written = crate::data::executor::checkpoint_key::write_keyed_checkpoint(
            gen_dir,
            &crdt_ckpt_key(0, 5, "orders"),
            b"whatever bytes",
        )
        .expect("write checkpoint");
        std::fs::rename(
            written,
            gen_dir.join(crdt_ckpt_key(0, 5, "users").file_name()),
        )
        .expect("rename");
    });
    drop(core);

    let mut restored = open_core_at(dir.path());
    let err = restored
        .load_crdt_checkpoints()
        .expect_err("a misnamed checkpoint inside a live generation must fail the load");
    assert!(err.to_string().contains("orders"), "{err}");
}

/// A `.ckpt` without a keyed frame is corruption of a real checkpoint.
#[test]
fn unkeyed_file_fails_the_load() {
    let dir = tempfile::tempdir().expect("tempdir");
    let core = open_core_at(dir.path());
    let ckpt_dir = crdt_ckpt_dir(&core.data_dir, core.core_id);
    publish(&ckpt_dir, |gen_dir| {
        std::fs::write(gen_dir.join("tenant-5.ckpt"), b"whatever bytes")
            .expect("write badly framed checkpoint");
    });
    drop(core);

    let mut restored = open_core_at(dir.path());
    restored
        .load_crdt_checkpoints()
        .expect_err("an unkeyed file inside a live generation must fail the load");
}

/// A corrupt manifest must fail the load, not read as "nothing published".
#[test]
fn corrupt_manifest_fails_the_load() {
    let dir = tempfile::tempdir().expect("tempdir");
    let core = open_core_at(dir.path());
    let ckpt_dir = crdt_ckpt_dir(&core.data_dir, core.core_id);
    std::fs::create_dir_all(&ckpt_dir).expect("create ckpt dir");
    std::fs::write(ckpt_dir.join(CRDT_CKPT_MANIFEST), b"not a frame")
        .expect("write garbage manifest");
    drop(core);

    let mut restored = open_core_at(dir.path());
    restored
        .load_crdt_checkpoints()
        .expect_err("a corrupt manifest must fail the load, not silently skip it");
}
