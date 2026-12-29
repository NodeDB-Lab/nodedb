use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::engine::sparse::btree_versioned::VersionedPut;
use crate::types::TenantId;

const DB: u64 = 0;
const TID: u64 = 1;

fn storage_key(surrogate: u32) -> StorageKey {
    StorageKey::for_surrogate(nodedb_types::Surrogate::new(surrogate))
}

fn seed_version(core: &crate::data::executor::core_loop::CoreLoop, doc: u32, t: i64, body: &[u8]) {
    core.sparse
        .versioned_put(VersionedPut {
            database_id: DB,
            tenant: TID,
            coll: "c",
            doc_id: &storage_key(doc),
            sys_from: t,
            valid_from_ms: 0,
            valid_until_ms: i64::MAX,
            body,
        })
        .unwrap();
}

fn seed_index(core: &crate::data::executor::core_loop::CoreLoop, doc: u32, t: i64) {
    core.sparse
        .versioned_index_put(VersionedIndexEntry {
            database_id: DB,
            tenant: TID,
            coll: "c",
            field: "status",
            value: "s:active",
            doc_id: &storage_key(doc),
            sys_from: t,
        })
        .unwrap();
}

fn index_lookup(core: &crate::data::executor::core_loop::CoreLoop) -> Vec<StorageKey> {
    core.sparse
        .versioned_index_lookup_as_of(DB, TID, "c", "status", "s:active", None)
        .unwrap()
}

#[test]
fn bitemporal_put_undo_removes_version_and_index() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());

    let t = 1_000;
    let d1 = storage_key(1);
    seed_version(&core, 1, t, b"v1");
    seed_index(&core, 1, t);

    assert!(
        core.sparse
            .versioned_get_current(DB, TID, "c", &d1)
            .unwrap()
            .is_some()
    );
    assert_eq!(index_lookup(&core), vec![d1]);

    let entry = UndoEntry::PutDocument {
        collection: "c".into(),
        document_id: d1,
        version_sys_from: t,
        index_tuples: vec![("status".into(), "s:active".into())],
        chain_hash_prior: None,
    };
    core.apply_undo_document(DB, TID, 0, entry).unwrap();

    assert!(
        core.sparse
            .versioned_get_current(DB, TID, "c", &d1)
            .unwrap()
            .is_none(),
        "version row must be physically gone"
    );
    assert!(index_lookup(&core).is_empty(), "index entry must be gone");
}

#[test]
fn bitemporal_delete_undo_restores_prior_live_version() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());

    // Live version at T1, then a tombstone at T2 (plus an index tombstone).
    let d1 = storage_key(1);
    seed_version(&core, 1, 1_000, b"v1");
    seed_index(&core, 1, 1_000);
    core.sparse
        .versioned_tombstone(DB, TID, "c", &d1, 2_000)
        .unwrap();
    core.sparse
        .versioned_index_tombstone(VersionedIndexEntry {
            database_id: DB,
            tenant: TID,
            coll: "c",
            field: "status",
            value: "s:active",
            doc_id: &d1,
            sys_from: 2_000,
        })
        .unwrap();

    // Tombstone hides the row.
    assert!(
        core.sparse
            .versioned_get_current(DB, TID, "c", &d1)
            .unwrap()
            .is_none()
    );

    let entry = UndoEntry::DeleteDocument {
        collection: "c".into(),
        document_id: d1,
        old_value: b"v1".to_vec(),
        version_sys_from: 2_000,
        index_tuples: vec![("status".into(), "s:active".into())],
        chain_hash_prior: None,
    };
    core.apply_undo_document(DB, TID, 0, entry).unwrap();

    // Removing the tombstone restores the prior live version as current.
    assert_eq!(
        core.sparse
            .versioned_get_current(DB, TID, "c", &d1)
            .unwrap(),
        Some(b"v1".to_vec())
    );
    assert_eq!(index_lookup(&core), vec![d1]);
}

#[test]
fn chain_hash_undo_restores_prior_and_removes_genesis() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let key = || {
        (
            crate::types::DatabaseId::new(DB),
            TenantId::new(TID),
            "c".to_string(),
        )
    };

    let head = |seq: u64, hash: &str| crate::types::hash_chain::ChainHead {
        seq,
        hash: hash.to_string(),
    };
    // Restore-to-prior case: map holds "h1", undo restores "h0".
    core.chain.heads.insert(key(), head(2, "h1"));
    let restore = UndoEntry::PutDocument {
        collection: "c".into(),
        document_id: storage_key(0),
        version_sys_from: 1,
        index_tuples: Vec::new(),
        chain_hash_prior: Some(Some(head(1, "h0"))),
    };
    core.apply_undo_document(DB, TID, 0, restore).unwrap();
    assert_eq!(core.chain.heads.get(&key()), Some(&head(1, "h0")));

    // Genesis case: undo removes the key entirely.
    let genesis = UndoEntry::PutDocument {
        collection: "c".into(),
        document_id: storage_key(0),
        version_sys_from: 1,
        index_tuples: Vec::new(),
        chain_hash_prior: Some(None),
    };
    core.apply_undo_document(DB, TID, 0, genesis).unwrap();
    assert!(!core.chain.heads.contains_key(&key()));
}

#[test]
fn put_undo_restores_the_prior_version_or_removes_the_row() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());

    // Overwrite case: "old" at 10, the put's "new" at 20. Undo removes
    // the version at 20, so "old" is current again. `undo` reads the row
    // through the entry's storage key, so the seeded row and the entry
    // share one surrogate.
    let key1 = storage_key(1);
    core.sparse.put(DB, TID, "c", &key1, b"old", 10).unwrap();
    core.sparse.put(DB, TID, "c", &key1, b"new", 20).unwrap();
    let overwrite = UndoEntry::PutDocument {
        collection: "c".into(),
        document_id: key1,
        version_sys_from: 20,
        index_tuples: Vec::new(),
        chain_hash_prior: None,
    };
    core.apply_undo_document(DB, TID, 0, overwrite).unwrap();
    assert_eq!(
        core.sparse.get(DB, TID, "c", &key1).unwrap(),
        Some(b"old".to_vec())
    );
    assert_eq!(
        core.sparse
            .versioned_latest_sys_from(DB, TID, "c", &key1)
            .unwrap(),
        Some(10),
        "the rolled-back version leaves no trace in history"
    );

    // Insert case: undo removes the only version.
    let key2 = storage_key(2);
    core.sparse
        .put(DB, TID, "c", &key2, b"inserted", 30)
        .unwrap();
    let insert = UndoEntry::PutDocument {
        collection: "c".into(),
        document_id: key2,
        version_sys_from: 30,
        index_tuples: Vec::new(),
        chain_hash_prior: None,
    };
    core.apply_undo_document(DB, TID, 0, insert).unwrap();
    assert!(core.sparse.get(DB, TID, "c", &key2).unwrap().is_none());
    assert_eq!(
        core.sparse
            .versioned_latest_sys_from(DB, TID, "c", &key2)
            .unwrap(),
        None
    );
}

#[test]
fn delete_undo_removes_the_tombstone() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());

    let key1 = storage_key(1);
    core.sparse.put(DB, TID, "c", &key1, b"prior", 10).unwrap();
    core.sparse.delete(DB, TID, "c", &key1, 20).unwrap();
    let entry = UndoEntry::DeleteDocument {
        collection: "c".into(),
        document_id: key1,
        old_value: b"prior".to_vec(),
        version_sys_from: 20,
        index_tuples: Vec::new(),
        chain_hash_prior: None,
    };
    core.apply_undo_document(DB, TID, 0, entry).unwrap();
    assert_eq!(
        core.sparse.get(DB, TID, "c", &key1).unwrap(),
        Some(b"prior".to_vec())
    );
}
