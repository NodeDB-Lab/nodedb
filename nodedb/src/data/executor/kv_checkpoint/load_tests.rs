use super::super::format::{KvCheckpointEntry, KvCheckpointManifest};
use super::super::index_format::KvCheckpointIndexes;
use super::super::paths::{KV_CKPT_MANIFEST, kv_ckpt_key};
use super::*;
use crate::data::executor::checkpoint_key::{
    read_keyed_checkpoint_expecting, write_keyed_checkpoint,
};
use nodedb_types::Surrogate;
use std::collections::HashSet;

/// A db-qualified collection name must recover the database id the restore
/// rebuilds the table key from — otherwise restored rows land under a key
/// live reads never compute, and the collection reads back empty.
#[test]
fn qualified_collection_recovers_its_database_id() {
    assert_eq!(database_id_from_qualified("users").unwrap(), 0);
    assert_eq!(database_id_from_qualified("2/orders").unwrap(), 2);
}

fn new_engine() -> crate::engine::kv::KvEngine {
    crate::engine::kv::KvEngine::new(0, 16, 0.75, 4, 64, 100, 128)
}

/// Build an engine holding the given rows through the real `KvEngine` write
/// path, so surrogates and expiry land exactly as production writes them.
fn engine_with(rows: &[(&[u8], &[u8], u64, u32)]) -> crate::engine::kv::KvEngine {
    let mut engine = new_engine();
    for (key, value, expire_at, surrogate) in rows {
        engine
            .put_with_absolute_expiry(
                crate::engine::kv::KvPutParams {
                    database_id: 0,
                    tenant_id: 7,
                    collection: "users",
                    key,
                    value,
                    ttl_ms: 0,
                    now_ms: 1_000,
                    surrogate: Surrogate(*surrogate),
                },
                *expire_at,
            )
            .expect("a bound row writes");
    }
    engine
}

/// The full disk round-trip: export a table (surrogates + absolute expiry
/// intact), encode, write, read back, decode, replay into a fresh engine.
/// Every row must return byte-identical, keep its surrogate, and keep its
/// exact expiry instant.
#[test]
fn checkpoint_file_roundtrips_rows_surrogates_and_expiry() {
    let expire = 9_999_999u64;
    let engine = engine_with(&[
        (b"alice", b"va", 0, 11),
        (b"bob", b"vb", expire, 22),
        (b"carol", b"vc", 0, 33),
    ]);

    let coll = engine.live_collections().next().expect("one collection");
    let entries: Vec<KvCheckpointEntry> = coll
        .table
        .expect("a collection with rows has a table")
        .export_entries_with_surrogates()
        .into_iter()
        .map(|e| KvCheckpointEntry {
            key: e.key,
            value: e.value,
            expire_at_ms: e.expire_at_ms,
            surrogate: e.surrogate.0,
            sys_from: e.sys_from,
        })
        .collect();
    assert_eq!(entries.len(), 3, "every live row must export");

    let written = KvCheckpointFile {
        format_version: KV_CKPT_FORMAT_VERSION,
        entries,
        history: Vec::new(),
        indexes: KvCheckpointIndexes::default(),
    };

    let tmp = tempfile::tempdir().expect("tempdir");
    let key = kv_ckpt_key(7, "users");
    let bytes = zerompk::to_msgpack_vec(&written).expect("encode");
    let path = write_keyed_checkpoint(tmp.path(), &key, &bytes).expect("write");

    let read_back = read_keyed_checkpoint_expecting(&path, &key).expect("read");
    let decoded: KvCheckpointFile = zerompk::from_msgpack(&read_back).expect("decode");
    assert_eq!(decoded, written, "the file must decode to what was written");

    // Replay into a fresh engine the way `restore_kv_checkpoint_collection`
    // does.
    let mut restored = new_engine();
    for entry in &decoded.entries {
        restored
            .put_with_absolute_expiry(
                crate::engine::kv::KvPutParams {
                    database_id: 0,
                    tenant_id: 7,
                    collection: "users",
                    key: &entry.key,
                    value: &entry.value,
                    ttl_ms: 0,
                    now_ms: 1_000,
                    surrogate: Surrogate(entry.surrogate),
                },
                entry.expire_at_ms,
            )
            .expect("a checkpointed row is bound");
    }

    for (key, want) in [
        (&b"alice"[..], &b"va"[..]),
        (&b"bob"[..], &b"vb"[..]),
        (&b"carol"[..], &b"vc"[..]),
    ] {
        assert_eq!(
            restored.get(0, 7, "users", key, 1_000).as_deref(),
            Some(want),
            "row must survive the round-trip byte-identical"
        );
    }

    // Surrogates survive: the restored row is still reachable by its stable
    // cross-engine identity.
    assert_eq!(
        restored
            .key_for_surrogate(0, 7, "users", Surrogate(11))
            .as_deref(),
        Some(&b"alice"[..])
    );
    assert_eq!(
        restored
            .key_for_surrogate(0, 7, "users", Surrogate(22))
            .as_deref(),
        Some(&b"bob"[..])
    );

    // The absolute expiry instant survives verbatim — not re-derived from
    // wall-clock elapsed time at restore.
    let meta = restored
        .get_ttl_meta(0, 7, "users", b"bob")
        .expect("bob has meta");
    assert!(meta.has_ttl);
    assert_eq!(
        meta.expire_at_ms, expire,
        "expiry must not drift on restore"
    );
    let alice_meta = restored
        .get_ttl_meta(0, 7, "users", b"alice")
        .expect("alice has meta");
    assert!(!alice_meta.has_ttl, "a persistent row must not gain a TTL");
}

/// The manifest is the only record of what a generation holds, and the
/// entire replay floor rests on it: it must survive the round-trip exactly.
#[test]
fn manifest_roundtrips_generation_and_stamp() {
    let replay = crate::data::executor::applied_prefix::ReplayStamp {
        prefix: 4_200,
        applied_above: vec![crate::data::executor::applied_prefix::stamp::LsnRange {
            start: 4_240,
            end: 4_242,
        }],
    };
    let written = KvCheckpointManifest {
        format_version: KV_CKPT_FORMAT_VERSION,
        generation: 9,
        replay: replay.clone(),
    };
    let tmp = tempfile::tempdir().expect("tempdir");
    let path = tmp.path().join(KV_CKPT_MANIFEST);
    let bytes = zerompk::to_msgpack_vec(&written).expect("encode");
    nodedb_wal::segment::write_checkpoint_framed(tmp.path(), KV_CKPT_MANIFEST, &bytes)
        .expect("write");

    let read_back = nodedb_wal::segment::read_checkpoint_framed(&path).expect("read");
    let decoded: KvCheckpointManifest = zerompk::from_msgpack(&read_back).expect("decode");
    assert_eq!(decoded.generation, 9);
    assert_eq!(decoded.format_version, KV_CKPT_FORMAT_VERSION);
    assert_eq!(decoded.replay, replay, "the stamp must survive exactly");
}

/// Ended versions round-trip through the checkpoint file: after a restore
/// every read at an earlier cut answers what it answered before, live rows
/// keep their `sys_from`, and a key deleted before the checkpoint still
/// reads at a cut before its delete.
#[test]
fn checkpoint_file_roundtrips_version_history() {
    use super::super::history_codec::{export_history, restore_versions};
    use nodedb_types::SystemTimeScope;

    let pinned = |ordinal| SystemTimeScope::Pinned {
        ordinal,
        cut_marker: 0,
    };
    let mut engine = new_engine();
    let put_at = |engine: &mut crate::engine::kv::KvEngine, key: &[u8], value: &[u8], at| {
        let guard = engine.open_write_scope(Some(at));
        engine
            .put(crate::engine::kv::KvPutParams {
                database_id: 0,
                tenant_id: 7,
                collection: "users",
                key,
                value,
                ttl_ms: 0,
                now_ms: 1_000,
                surrogate: Surrogate(u32::from(key[0])),
            })
            .expect("a bound row writes");
        engine.close_write_scope(guard);
    };
    put_at(&mut engine, b"a", b"a1", 100);
    put_at(&mut engine, b"a", b"a2", 200);
    put_at(&mut engine, b"b", b"b1", 100);
    let guard = engine.open_write_scope(Some(300));
    engine.delete(0, 7, "users", &[b"b".to_vec()], 1_000);
    engine.close_write_scope(guard);

    let coll = engine.live_collections().next().expect("one collection");
    let table = coll.table.expect("a table");
    let written = KvCheckpointFile {
        format_version: KV_CKPT_FORMAT_VERSION,
        entries: table
            .export_entries_with_surrogates()
            .into_iter()
            .map(|e| KvCheckpointEntry {
                key: e.key,
                value: e.value,
                expire_at_ms: e.expire_at_ms,
                surrogate: e.surrogate.0,
                sys_from: e.sys_from,
            })
            .collect(),
        history: export_history(table),
        indexes: KvCheckpointIndexes::default(),
    };
    let bytes = zerompk::to_msgpack_vec(&written).expect("encode");
    let decoded: KvCheckpointFile = zerompk::from_msgpack(&bytes).expect("decode");
    assert_eq!(decoded, written);

    let mut restored = new_engine();
    for entry in &decoded.entries {
        restored
            .restore_live_row(
                crate::engine::kv::KvPutParams {
                    database_id: 0,
                    tenant_id: 7,
                    collection: "users",
                    key: &entry.key,
                    value: &entry.value,
                    ttl_ms: 0,
                    now_ms: 1_000,
                    surrogate: Surrogate(entry.surrogate),
                },
                entry.expire_at_ms,
                entry.sys_from,
            )
            .expect("a checkpointed row is bound");
    }
    for key_history in &decoded.history {
        restored
            .restore_key_history(
                0,
                7,
                "users",
                &key_history.key,
                restore_versions(key_history),
            )
            .expect("a checkpointed history merges");
    }

    let read = |key: &[u8], scope| {
        restored
            .get_at(0, 7, "users", key, scope, 1_000)
            .map(|(value, _)| value)
    };
    assert_eq!(read(b"a", pinned(150)), Some(b"a1".to_vec()));
    assert_eq!(read(b"a", pinned(250)), Some(b"a2".to_vec()));
    assert_eq!(read(b"b", pinned(250)), Some(b"b1".to_vec()));
    assert_eq!(read(b"b", pinned(350)), None);
    assert_eq!(read(b"a", SystemTimeScope::Current), Some(b"a2".to_vec()));
    assert_eq!(read(b"b", SystemTimeScope::Current), None);
}

/// Entries still sitting in the rehash source are live rows. An export that
/// walked only the primary slots would silently drop them while the
/// checkpoint reported an LSN claiming they were durable.
#[test]
fn export_includes_entries_mid_rehash() {
    use crate::engine::kv::hash_table::KvHashTable;

    // Drive the table until an incremental rehash is actually in flight, so
    // the test cannot silently degrade into asserting the easy case.
    let mut table = KvHashTable::new(4, 0.5, 1, 64);
    let mut inserted = 0u32;
    while !table.is_rehashing() {
        let key = format!("k{inserted}");
        table.put(key.as_bytes(), b"v", 0, Surrogate(inserted + 1), 1);
        inserted += 1;
        assert!(
            inserted < 1_000,
            "table never entered an incremental rehash"
        );
    }

    let exported = table.export_entries_with_surrogates();
    assert_eq!(
        exported.len(),
        table.len(),
        "export must yield every live row, including those still sitting in \
         the rehash source and not yet migrated into the primary slots"
    );
    let surrogates: HashSet<u32> = exported.iter().map(|e| e.surrogate.0).collect();
    assert_eq!(
        surrogates.len(),
        inserted as usize,
        "every row must keep its own distinct surrogate across the export"
    );
}

/// A core rooted at `dir`, so a corrupt manifest can be planted on disk and
/// then read back through the real boot-time load path.
fn open_core_at(dir: &std::path::Path) -> CoreLoop {
    use std::sync::Arc;

    use nodedb_bridge::buffer::RingBuffer;
    use nodedb_types::OrdinalClock;

    use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};

    let hlc = Arc::new(OrdinalClock::new());
    let (req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
    let (resp_tx, _resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
    drop(req_tx); // no requests are dispatched in this test
    CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            req_rx,
            resp_tx,
            dir,
            hlc,
            crate::data::executor::core_loop::test_governor(),
        ),
    )
    .expect("CoreLoop::open")
}

/// A manifest that exists but is corrupt (truncated / bad frame) must fail
/// the load, not be treated as absent: KV has no redb store behind it, so
/// the checkpoint is the only non-WAL home of its rows once the WAL below
/// its LSN has been truncated. Silently skipping it would be permanent,
/// unannounced data loss.
#[test]
fn corrupt_manifest_fails_the_load() {
    let dir = tempfile::tempdir().expect("tempdir");
    let core = open_core_at(dir.path());
    let ckpt_dir = kv_ckpt_dir(&core.data_dir, core.core_id);
    std::fs::create_dir_all(&ckpt_dir).expect("create ckpt dir");
    let manifest_path = ckpt_dir.join(KV_CKPT_MANIFEST);
    std::fs::write(&manifest_path, b"not a valid checkpoint frame")
        .expect("write garbage manifest");
    drop(core);

    let mut restored = open_core_at(dir.path());
    restored
        .load_kv_checkpoints()
        .expect_err("a corrupt manifest must fail the load, not silently skip it");
}

/// A manifest whose replay stamp has an applied range at or below its
/// prefix is malformed. Gating replay on it could skip a record no
/// generation holds, so the load fails instead.
#[test]
fn a_manifest_with_a_malformed_stamp_fails_the_load() {
    let dir = tempfile::tempdir().expect("tempdir");
    let core = open_core_at(dir.path());
    let ckpt_dir = kv_ckpt_dir(&core.data_dir, core.core_id);
    std::fs::create_dir_all(&ckpt_dir).expect("create ckpt dir");
    let manifest = KvCheckpointManifest {
        format_version: KV_CKPT_FORMAT_VERSION,
        generation: 0,
        replay: crate::data::executor::applied_prefix::ReplayStamp {
            prefix: 10,
            applied_above: vec![crate::data::executor::applied_prefix::stamp::LsnRange {
                start: 5,
                end: 12,
            }],
        },
    };
    let bytes = zerompk::to_msgpack_vec(&manifest).expect("encode");
    nodedb_wal::segment::write_checkpoint_framed(&ckpt_dir, KV_CKPT_MANIFEST, &bytes)
        .expect("write manifest");
    drop(core);

    let mut restored = open_core_at(dir.path());
    let error = restored
        .load_kv_checkpoints()
        .expect_err("a malformed stamp must fail the load");
    assert!(
        error.to_string().contains("replay stamp"),
        "the error names the stamp: {error}"
    );
}
