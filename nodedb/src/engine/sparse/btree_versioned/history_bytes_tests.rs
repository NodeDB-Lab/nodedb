// SPDX-License-Identifier: BUSL-1.1

use nodedb_types::{StorageKey, Surrogate};
use redb::{ReadableDatabase, ReadableTable};

use super::super::value::VersionedIndexEntry;
use super::*;

fn open_temp() -> (SparseEngine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let engine = SparseEngine::open(&dir.path().join("h.redb")).unwrap();
    (engine, dir)
}

fn doc_key(surrogate: u32) -> StorageKey {
    StorageKey::for_surrogate(Surrogate::new(surrogate))
}

#[test]
fn parse_history_key_handles_collection_and_legacy_tenant_keys() {
    assert_eq!(parse_history_key("3:7:users"), Some((3, 7, Some("users"))));
    assert_eq!(parse_history_key("3:7"), Some((3, 7, None)));
    assert_eq!(parse_history_key("x:7:users"), None);
}

#[test]
fn a_key_names_its_collection() {
    assert_eq!(
        key_scope("3:7:users:0000002a\u{0}00000000000000000010"),
        Some((3, 7, "users"))
    );
    assert_eq!(
        key_scope("3:7:users:email:a@b:0000002a\u{0}00000000000000000010"),
        Some((3, 7, "users"))
    );
    assert_eq!(key_scope("3:7:users"), None);
}

#[test]
fn live_inserts_charge_zero_reclaimable_history_while_storage_bytes_track_total() {
    let (engine, _dir) = open_temp();
    for id in 1..=5 {
        engine
            .put(0, 1, "orders", &doc_key(id), &[b'a'; 512], id as i64 * 100)
            .unwrap();
    }
    assert_eq!(
        engine.document_history_bytes(0, 1).unwrap(),
        0,
        "live on-disk rows are not reclaimable history"
    );
    let storage = engine.storage_bytes_snapshot().unwrap();
    let orders_bytes = storage
        .iter()
        .find(|r| r.0.as_u64() == 0 && r.1.as_u64() == 1 && r.2 == "orders")
        .map_or(0, |r| r.3);
    assert!(
        orders_bytes > 2560,
        "storage bytes still count live rows: {orders_bytes}"
    );
}

#[test]
fn overwrites_deletes_and_purges_track_exact_reclaimable_history() {
    let (engine, _dir) = open_temp();
    let k = doc_key(1);
    let payload_v1 = vec![b'1'; 200];
    let payload_v2 = vec![b'2'; 300];
    engine.put(0, 1, "orders", &k, &payload_v1, 100).unwrap();
    assert_eq!(engine.document_history_bytes(0, 1).unwrap(), 0);

    // Overwrite: v1 becomes superseded (reclaimable), v2 is live (not charged).
    engine.put(0, 1, "orders", &k, &payload_v2, 200).unwrap();
    let v1_stored = super::super::key::versioned_doc_key(0, 1, "orders", &k, 100).len() + 17 + 200;
    assert_eq!(
        engine.document_history_bytes(0, 1).unwrap(),
        v1_stored as u64,
        "only superseded version counts as reclaimable history"
    );

    // Tombstone: both v2 and the tombstone become reclaimable.
    engine.delete(0, 1, "orders", &k, 300).unwrap();
    let after_delete = engine.document_history_bytes(0, 1).unwrap();
    assert!(
        after_delete > v1_stored as u64,
        "deleting makes live row + tombstone reclaimable"
    );

    // Purge below 250 removes v1 only (v2 visible at 250, tombstone at 300).
    let (purged_v1, _) = engine
        .purge_document_versions_below(0, 1, "orders", 250)
        .unwrap();
    assert_eq!(purged_v1, 1);
    let after_partial_purge = engine.document_history_bytes(0, 1).unwrap();
    assert_eq!(after_delete - after_partial_purge, v1_stored as u64);

    // Purge above tombstone removes everything; history returns to zero.
    let (purged_rest, _) = engine
        .purge_document_versions_below(0, 1, "orders", 400)
        .unwrap();
    assert_eq!(purged_rest, 2);
    assert_eq!(engine.document_history_bytes(0, 1).unwrap(), 0);
}

#[test]
fn versioned_indexes_and_drops_track_reclaimable_only() {
    let (engine, _dir) = open_temp();
    let k1 = doc_key(1);
    let idx = |val: &'static str, sys_from: i64| VersionedIndexEntry {
        database_id: 0,
        tenant: 2,
        coll: "docs",
        field: "email",
        value: val,
        doc_id: &k1,
        sys_from,
    };

    engine.versioned_index_put(idx("a@x", 100)).unwrap();
    assert_eq!(engine.document_history_bytes(0, 2).unwrap(), 0);

    // Tombstone makes the index entry + tombstone reclaimable.
    engine.versioned_index_tombstone(idx("a@x", 200)).unwrap();
    assert!(engine.document_history_bytes(0, 2).unwrap() > 0);

    let txn = engine.db.begin_write().unwrap();
    engine
        .versioned_index_drop_field_in_txn(&txn, 0, 2, "docs", "email")
        .unwrap();
    txn.commit().unwrap();
    assert_eq!(engine.document_history_bytes(0, 2).unwrap(), 0);
}

#[test]
fn per_collection_entries_and_legacy_key_migration_work_safely() {
    let (engine, _dir) = open_temp();
    let k1 = doc_key(1);
    engine.put(0, 1, "strict_coll", &k1, b"v1", 100).unwrap();
    engine.put(0, 1, "strict_coll", &k1, b"v2", 200).unwrap();
    engine.put(0, 1, "loose_coll", &k1, b"a1", 100).unwrap();
    engine.put(0, 1, "loose_coll", &k1, b"a2", 200).unwrap();

    let entries = engine.document_history_entries_for_tenant(0, 1).unwrap();
    assert_eq!(entries.len(), 2);
    assert!(
        entries
            .iter()
            .any(|(c, b)| c.as_deref() == Some("strict_coll") && *b > 0)
    );
    assert!(
        entries
            .iter()
            .any(|(c, b)| c.as_deref() == Some("loose_coll") && *b > 0)
    );

    // Seed a legacy "{db}:{tenant}" row into DOCUMENT_HISTORY_BYTES.
    {
        let txn = engine.db.begin_write().unwrap();
        {
            let mut t = txn.open_table(DOCUMENT_HISTORY_BYTES).unwrap();
            t.insert("0:1", 40u64).unwrap();
        }
        txn.commit().unwrap();
    }
    let with_legacy = engine.document_history_entries().unwrap();
    assert!(
        with_legacy
            .iter()
            .any(|(db, tid, coll, b)| *db == 0 && *tid == 1 && coll.is_none() && *b == 40)
    );

    // Negative adjustment overflowing per-collection drains the legacy row cleanly.
    let mut delta = StorageDelta::default();
    delta.add(0, 1, "loose_coll", -500);
    let txn = engine.db.begin_write().unwrap();
    apply_reclaimable_delta(&txn, delta).unwrap();
    txn.commit().unwrap();

    let after = engine.document_history_entries_for_tenant(0, 1).unwrap();
    assert!(
        !after
            .iter()
            .any(|(c, _)| c.as_deref() == Some("loose_coll"))
    );
    assert!(!after.iter().any(|(c, _)| c.is_none()));
    assert!(
        after
            .iter()
            .any(|(c, b)| c.as_deref() == Some("strict_coll") && *b > 0)
    );
}

#[test]
fn collection_drop_clears_history_to_zero() {
    let (engine, _dir) = open_temp();
    let k1 = doc_key(1);
    engine.put(0, 1, "drop_me", &k1, b"old", 100).unwrap();
    engine.put(0, 1, "drop_me", &k1, b"new", 200).unwrap();
    engine.put(0, 1, "keep_me", &k1, b"kold", 100).unwrap();
    engine.put(0, 1, "keep_me", &k1, b"knew", 200).unwrap();

    let drop_before = engine.document_history_bytes(0, 1).unwrap();
    assert!(drop_before > 0);
    engine
        .delete_all_versioned_for_collection(0, 1, "drop_me")
        .unwrap();
    let drop_after = engine.document_history_bytes(0, 1).unwrap();
    assert!(drop_after > 0 && drop_after < drop_before);

    let remaining = engine.document_history_entries_for_tenant(0, 1).unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].0.as_deref(), Some("keep_me"));
    // Verify no stale keys remain in DOCUMENTS_VERSIONED for drop_me.
    let txn = engine.db.begin_read().unwrap();
    let t = txn
        .open_table(super::super::doc::DOCUMENTS_VERSIONED)
        .unwrap();
    assert_eq!(t.iter().unwrap().count(), 2);
}
