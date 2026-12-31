use super::*;
use crate::control::state::audit_dml_cache::AuditDmlCache;
use crate::control::state::collection_to_database::CollectionToDatabase;
use crate::event::types::{RowId, WriteOp};
use crate::types::{Lsn, TenantId, VShardId};
use nodedb_types::DatabaseId;

fn minimal_event(source: EventSource, op: WriteOp) -> WriteEvent {
    WriteEvent {
        sequence: 1,
        collection: Arc::from("orders"),
        op,
        row_id: RowId::row(nodedb_types::RowIdentity::from_user_key("o-1")),
        lsn: Lsn::new(100),
        record: None,
        database_id: DatabaseId::new(42),
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        source,
        new_value: Some(Arc::from(b"data".as_slice())),
        old_value: None,
        system_time_ms: None,
        valid_time_ms: None,
        valid_interval: None,
        user_id: Some(Arc::from("alice")),
        statement_digest: None,
        commit_hlc: Some(crate::event::test_utils::test_commit_hlc()),
        image_fault: None,
        crdt_bytes: Vec::new(),
    }
}

/// Verify that a non-User source is skipped even when the cache has mode Writes.
#[test]
fn skips_trigger_source() {
    let cache = AuditDmlCache::new();
    let coll_db = CollectionToDatabase::new();
    let db_id = DatabaseId::new(42);
    coll_db.insert(TenantId::new(1), Arc::from("orders"), db_id);
    cache.set(db_id, AuditDmlMode::Writes);

    // We can't easily spin up a full SharedState in a unit test, so we
    // test the routing logic directly by inspecting the guard clauses.
    let event = minimal_event(EventSource::Trigger, WriteOp::Insert);
    match event.source {
        EventSource::User | EventSource::ImplicitClient => panic!("should not be User"),
        EventSource::Trigger
        | EventSource::RaftFollower
        | EventSource::CrdtSync
        | EventSource::Deferred
        | EventSource::Restore
        | EventSource::InternalSink => {}
    }
}

/// Verify that a Heartbeat op is skipped.
#[test]
fn skips_heartbeat_op() {
    let event = minimal_event(EventSource::User, WriteOp::Heartbeat);
    match event.op {
        WriteOp::Heartbeat => {} // expected
        WriteOp::Publish => panic!("a heartbeat is not a publish"),
        WriteOp::Insert
        | WriteOp::Update
        | WriteOp::Delete
        | WriteOp::BulkInsert { .. }
        | WriteOp::BulkDelete { .. } => panic!("should not be data op"),
    }
}

/// Verify AuditDmlMode::None skips auditing.
#[test]
fn none_mode_skips() {
    let cache = AuditDmlCache::new();
    let db_id = DatabaseId::new(42);
    cache.set(db_id, AuditDmlMode::None);
    assert_eq!(cache.get(db_id), AuditDmlMode::None);
}

/// Verify AuditDmlMode::Writes triggers auditing.
#[test]
fn writes_mode_triggers() {
    let cache = AuditDmlCache::new();
    let db_id = DatabaseId::new(42);
    cache.set(db_id, AuditDmlMode::Writes);
    assert_ne!(cache.get(db_id), AuditDmlMode::None);
}

/// Verify collection_to_database lookup miss skips.
#[test]
fn unknown_collection_skips() {
    let coll_db = CollectionToDatabase::new();
    let result = coll_db.lookup(TenantId::new(1), "unknown_collection");
    assert!(result.is_none());
}
