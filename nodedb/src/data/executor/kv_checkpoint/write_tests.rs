use nodedb_types::Surrogate;

use crate::data::executor::crdt_checkpoint::open_core_at;

/// A 255-byte collection name checkpoints under a short file name and
/// restores its rows under the full name.
#[test]
fn long_collection_name_checkpoints_and_restores() {
    let dir = tempfile::tempdir().expect("tempdir");
    let collection = "k".repeat(255);

    let mut core = open_core_at(dir.path());
    core.kv_engine
        .put_with_absolute_expiry(
            crate::engine::kv::KvPutParams {
                database_id: 0,
                tenant_id: 7,
                collection: &collection,
                key: b"alice",
                value: b"va",
                ttl_ms: 0,
                now_ms: 1_000,
                surrogate: Surrogate(11),
            },
            0,
        )
        .expect("a bound row writes");
    core.checkpoint_kv_engines()
        .expect("a long-named collection must publish");
    drop(core);

    let mut restored = open_core_at(dir.path());
    restored.load_kv_checkpoints().expect("load must succeed");
    let restored_rows: Vec<(String, usize)> = restored
        .kv_engine
        .live_collections()
        .map(|c| (c.collection.to_string(), c.table.map_or(0, |t| t.len())))
        .collect();
    assert_eq!(restored_rows, vec![(collection, 1)]);
}
