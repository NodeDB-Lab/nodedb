use super::super::format::{VECTOR_CKPT_FORMAT_VERSION, VectorCheckpointManifest};
use super::super::paths::VECTOR_CKPT_MANIFEST;
use super::super::test_support::open_core_at;
use super::*;

/// An absent checkpoint directory is not corruption — a fresh data
/// directory must load cleanly with nothing restored.
#[test]
fn absent_dir_is_ok() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = open_core_at(dir.path());
    core.load_vector_checkpoints()
        .expect("an absent checkpoint dir must not be treated as corruption");
    assert!(core.vector_collections.is_empty());
}

/// A manifest that exists but is corrupt must fail the load, not be treated
/// as absent: the WAL below the generation it names may already be gone, so
/// silently restoring nothing is permanent, unannounced data loss.
#[test]
fn corrupt_manifest_fails_the_load() {
    let dir = tempfile::tempdir().expect("tempdir");
    let core = open_core_at(dir.path());
    let ckpt_dir = vector_ckpt_dir(&core.data_dir, core.core_id);
    std::fs::create_dir_all(&ckpt_dir).expect("create ckpt dir");
    std::fs::write(
        ckpt_dir.join(VECTOR_CKPT_MANIFEST),
        b"not a valid checkpoint frame",
    )
    .expect("write garbage manifest");
    drop(core);

    let mut restored = open_core_at(dir.path());
    restored
        .load_vector_checkpoints()
        .expect_err("a corrupt manifest must fail the load, not silently skip it");
}

/// A manifest from a future format must be refused rather than misparsed.
#[test]
fn unknown_manifest_version_is_rejected() {
    let dir = tempfile::tempdir().expect("tempdir");
    let core = open_core_at(dir.path());
    let ckpt_dir = vector_ckpt_dir(&core.data_dir, core.core_id);
    std::fs::create_dir_all(&ckpt_dir).expect("create ckpt dir");
    let bytes = zerompk::to_msgpack_vec(&VectorCheckpointManifest {
        format_version: VECTOR_CKPT_FORMAT_VERSION + 1,
        generation: 0,
        replay: crate::types::replay_stamp::ReplayStamp::default(),
    })
    .expect("encode");
    nodedb_wal::segment::write_checkpoint_framed(&ckpt_dir, VECTOR_CKPT_MANIFEST, &bytes)
        .expect("write");
    drop(core);

    let mut restored = open_core_at(dir.path());
    restored
        .load_vector_checkpoints()
        .expect_err("a manifest this build cannot read must fail the load");
}

/// A `.ckpt` file inside the live generation whose bytes are not a valid
/// frame must fail the load, not be skipped.
#[test]
fn corrupt_index_file_fails_the_load() {
    let dir = tempfile::tempdir().expect("tempdir");
    let core = open_core_at(dir.path());
    let ckpt_dir = vector_ckpt_dir(&core.data_dir, core.core_id);
    let gen_dir = vector_ckpt_gen_dir(&ckpt_dir, 0);
    std::fs::create_dir_all(&gen_dir).expect("create gen dir");
    let name = super::super::paths::vector_ckpt_key(0, 1, "docs").file_name();
    std::fs::write(gen_dir.join(name), b"garbage").expect("write garbage index");
    let bytes = super::super::format::test_manifest_bytes(0);
    nodedb_wal::segment::write_checkpoint_framed(&ckpt_dir, VECTOR_CKPT_MANIFEST, &bytes)
        .expect("write manifest");
    drop(core);

    let mut restored = open_core_at(dir.path());
    restored
        .load_vector_checkpoints()
        .expect_err("a corrupt index file must fail the load, not skip it");
}

/// An unfielded single-insert `VectorPut` record at `lsn`, its vector bound
/// to a surrogate numbered after the LSN.
fn vector_put(lsn: u64, vector: Vec<f32>) -> nodedb_wal::WalRecord {
    let dim = vector.len();
    let payload = crate::control::server::wal_dispatch::encode_vector_put_payload(
        "emb",
        &vector,
        dim,
        "",
        nodedb_types::Surrogate::new(lsn as u32),
        None,
    )
    .expect("encode put");
    nodedb_wal::WalRecord::new(nodedb_wal::record::WalRecordArgs {
        record_type: nodedb_wal::record::RecordType::VectorPut as u32,
        lsn,
        tenant_id: 1,
        vshard_id: 0,
        database_id: 0,
        payload,
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("build record")
}

/// Record B at LSN 30 applies and the checkpoint is written while record A
/// at LSN 20 is still on its way. A applies after the checkpoint, and the
/// core stops before another one. Replay applies A once and skips B, so
/// the replayed index equals the live one.
#[test]
fn a_vector_write_in_flight_at_a_checkpoint_replays_once() {
    use crate::engine::vector::hnsw::HnswParams;

    let dir = tempfile::tempdir().expect("tempdir");
    let key = CoreLoop::vector_index_key(0, 1, "emb", "");
    let live = {
        let mut core = open_core_at(dir.path());
        core.floors
            .applied_prefix
            .observe_outcome_floor(Lsn::new(10));
        let mut collection = VectorCollection::new(3, HnswParams::default());
        collection.insert(vec![0.0, 0.0, 1.0]).unwrap();
        core.vector_collections.insert(key.clone(), collection);
        core.floors.applied_prefix.note_applied(Lsn::new(30));
        core.checkpoint_vector_indexes().expect("checkpoint");
        if let Some(collection) = core.vector_collections.get_mut(&key) {
            collection.insert(vec![1.0, 0.0, 0.0]).unwrap();
        }
        core.floors.applied_prefix.note_applied(Lsn::new(20));
        core.vector_collections.get(&key).map(|c| c.len())
    };
    assert_eq!(live, Some(2));

    let mut restored = open_core_at(dir.path());
    restored.load_vector_checkpoints().expect("load");
    assert_eq!(
        restored.vector_collections.get(&key).map(|c| c.len()),
        Some(1),
        "the checkpoint holds B and not A"
    );
    restored.replay_vector_wal(
        &[
            vector_put(20, vec![1.0, 0.0, 0.0]),
            vector_put(30, vec![0.0, 0.0, 1.0]),
        ],
        1,
        &nodedb_wal::TombstoneSet::new(),
        &crate::wal::redo::replay_origin::GroupedReplayOrigins::default(),
    );
    assert_eq!(
        restored.vector_collections.get(&key).map(|c| c.len()),
        live,
        "replay applies A once and never applies B again"
    );
}
