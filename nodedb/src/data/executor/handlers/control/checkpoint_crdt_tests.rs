use loro::LoroValue;
use nodedb_types::DatabaseId;

use crate::data::executor::crdt_checkpoint::open_core_at;
use crate::types::TenantId;

/// State that has left the core between two cycles must not reload at boot.
/// The flush reports the core's floor either way, so the WAL records that
/// removed it can be deleted. The previous generation's file must not stay
/// reachable, or the collection comes back at every boot.
#[test]
fn state_dropped_between_cycles_does_not_survive_the_next_one() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = open_core_at(dir.path());
    let db = DatabaseId::DEFAULT;
    let tid = TenantId::new(7);

    core.get_crdt_engine(db, tid)
        .expect("create CRDT engine")
        .doc_upsert("orders", "row-1", &[("qty", LoroValue::I64(2))])
        .expect("write a CRDT row");
    let first = core
        .checkpoint_crdt_engines()
        .expect("first flush must publish");
    assert_eq!(
        first.files_written, 1,
        "the collection holding state must be written"
    );

    // The tenant's engine is evicted from this core — a tenant purge, or a
    // vShard that moved away.
    core.crdt_engines.remove(&(db, tid));
    let second = core
        .checkpoint_crdt_engines()
        .expect("second flush must publish");
    assert_eq!(
        second.files_written, 0,
        "state absent from the core must contribute no file to the new generation"
    );
    drop(core);

    let mut restored = open_core_at(dir.path());
    restored.load_crdt_checkpoints().expect("load must succeed");
    assert!(
        restored.crdt_engines.is_empty(),
        "a collection absent from the published generation must not reload"
    );
}

/// A 255-byte collection name checkpoints under a short file name and
/// restores under its full name.
#[test]
fn long_collection_name_checkpoints_and_restores() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = open_core_at(dir.path());
    let db = DatabaseId::DEFAULT;
    let tid = TenantId::new(7);
    let collection = "o".repeat(255);

    core.get_crdt_engine(db, tid)
        .expect("create CRDT engine")
        .doc_upsert(&collection, "row-1", &[("qty", LoroValue::I64(2))])
        .expect("write a CRDT row");
    let outcome = core
        .checkpoint_crdt_engines()
        .expect("a long-named collection must publish");
    assert_eq!(outcome.files_written, 1);
    drop(core);

    let mut restored = open_core_at(dir.path());
    restored.load_crdt_checkpoints().expect("load must succeed");
    let names = restored
        .crdt_engines
        .get(&(db, tid))
        .map(|engine| engine.collection_names())
        .unwrap_or_default();
    assert_eq!(names, vec![collection]);
}
