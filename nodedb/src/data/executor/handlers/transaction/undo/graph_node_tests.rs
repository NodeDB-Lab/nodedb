use super::*;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::point::apply_put::PointPutParams;
use crate::data::executor::handlers::transaction::redo_apply::test_commit::doc_delete_sub_record;
use crate::engine::document::store::CollectionConfig;
use crate::types::TenantId;
use nodedb_types::Surrogate;

const DB: u64 = 0;
const TID: u64 = 1;
const COLL: &str = "c";
const PK: &str = "doc1";

/// Register the collection config (secondary index on `status`) and the
/// schemaless vector params (field `emb`), matching the parity fixture in
/// `rollback.rs` — this file only needs it to seed a real document before
/// exercising the node-tombstone undo path.
fn register(core: &mut CoreLoop) {
    core.doc_configs.insert(
        (
            nodedb_types::DatabaseId::new(DB),
            TenantId::new(TID),
            COLL.to_string(),
        ),
        CollectionConfig::new(COLL).with_index("status"),
    );
    core.maintain_registered_paths_for_test();
}

fn doc_bytes() -> Vec<u8> {
    use nodedb_types::Value;
    let mut obj = std::collections::HashMap::new();
    obj.insert("status".to_string(), Value::String("active".into()));
    nodedb_types::value_to_msgpack(&Value::Object(obj)).unwrap()
}

/// Autocommit PUT via `apply_point_put` inside a self-owned redb txn (mirrors
/// `execute_point_put`).
fn autocommit_put(core: &mut CoreLoop) {
    let value = doc_bytes();
    let txn = core.sparse.begin_write().unwrap();
    core.apply_point_put(
        &txn,
        PointPutParams {
            resolved_targets: &[],
            database_id: DB,
            tid: TID,
            collection: COLL,
            storage_key: crate::engine::document::store::StorageKey::for_surrogate(Surrogate::new(
                1,
            )),
            surrogate: Surrogate::new(1),
            value: &value,
            index_text: true,
            user_roles: &[],
            enforce: true,
            unique: crate::data::executor::enforcement::unique::UniqueJudge::Row,
            wal_lsn: None,
            guards: crate::data::executor::enforcement::typeguard::GuardScope::Document,
            valid_time: Default::default(),
        },
    )
    .unwrap();
    txn.commit().unwrap();
}

#[test]
fn mark_node_returns_true_only_on_first_insert() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _t, _r) = make_core_with_dir(dir.path());
    assert!(
        core.mark_node_deleted(DB, TID, COLL, PK),
        "first mark newly inserts"
    );
    assert!(
        !core.mark_node_deleted(DB, TID, COLL, PK),
        "second mark is a no-op (already present)"
    );
    assert!(
        !core.is_node_deleted(DB, TID, "other", PK),
        "the mark scopes to the row's collection"
    );
    core.unmark_node_deleted(DB, TID, COLL, PK);
    assert!(!core.is_node_deleted(DB, TID, COLL, PK));
}

/// A tx DELETE of a document whose node a PRIOR committed op already tombstoned
/// must NOT un-mark that node on rollback — the pre-existing tombstone survives.
#[test]
fn tx_delete_rollback_preserves_pre_existing_node_tombstone() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _t, _r) = make_core_with_dir(dir.path());
    register(&mut core);
    autocommit_put(&mut core);

    // A prior committed op already marked this node deleted.
    assert!(core.mark_node_deleted(DB, TID, COLL, PK));
    assert!(core.is_node_deleted(DB, TID, COLL, PK));

    let undo_log =
        core.install_with_undo_for_test(TID, 20, vec![doc_delete_sub_record(COLL, PK, 1)]);
    // The delete's mark was a no-op (already marked) → no MarkNodeDeleted undo
    // was captured, so rollback must leave the tombstone intact.
    assert!(
        !undo_log
            .iter()
            .any(|e| matches!(e, UndoEntry::MarkNodeDeleted { .. })),
        "no MarkNodeDeleted undo when the node was already marked"
    );

    core.rollback_undo_log(DB, TID, undo_log)
        .expect("rollback must succeed");

    assert!(
        core.is_node_deleted(DB, TID, COLL, PK),
        "pre-existing node tombstone must survive rollback"
    );
}

#[test]
fn tx_edge_put_to_deleted_node_records_no_phantom_undo() {
    use crate::bridge::envelope::Status;

    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let tenant = TenantId::new(TID);

    // The destination node is soft-deleted, so the edge insert is rejected by
    // `execute_edge_put`'s dangling-endpoint validation BEFORE any store write.
    core.mark_node_deleted(DB, TID, "c", "bob");

    let task = make_default_task();
    let mut undo_log: Vec<UndoEntry> = Vec::new();
    let resp = core.execute_edge_put_with_undo(
        &task,
        crate::data::executor::handlers::graph::EdgePutParams {
            tid: TID,
            collection: "c",
            src_id: "alice",
            label: "KNOWS",
            dst_id: "bob",
            edge_id: "",
            properties: b"p1",
            src_surrogate: nodedb_types::Surrogate::new(1),
            dst_surrogate: nodedb_types::Surrogate::new(2),
            valid_from_ms: None,
            valid_until_ms: None,
        },
        Some(&mut undo_log),
    );

    assert_eq!(
        resp.status,
        Status::Error,
        "an edge insert to a deleted node must be rejected"
    );
    assert!(
        undo_log.is_empty(),
        "a rejected insert must record no undo entry: it wrote no edge version \
         for a rollback to remove"
    );
    assert!(
        core.edge_store
            .get_edge(DB, tenant, "c", "alice", "KNOWS", "bob")
            .unwrap()
            .is_none(),
        "the rejected insert must not have written any edge version"
    );
}
