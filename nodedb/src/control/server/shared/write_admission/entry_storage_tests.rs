use super::*;
use crate::control::wal_replication::ReplicatedEventSource;
use crate::control::wal_replication::types::RedoBody;

fn redo_entry(
    body: RedoBody,
    adds_storage: bool,
    calvin: Option<crate::control::wal_replication::types::CalvinRedoMeta>,
) -> ReplicatedEntry {
    ReplicatedEntry::new(
        1,
        0,
        0,
        ReplicatedWrite::TransactionRedo {
            body,
            collections: vec!["c".into()],
            event_source: ReplicatedEventSource::from(crate::event::EventSource::User),
            origin: nodedb_physical::physical_plan::RedoOrigin::Commit,
            calvin,
            snapshot_ordinal: None,
            adds_storage,
        },
    )
}

fn chunked() -> RedoBody {
    RedoBody::Chunked {
        stream: crate::wal::RedoStreamId::Session {
            vshard: 0,
            idempotency_key: 1,
        },
        count: 4,
        len: 1 << 20,
        keys: Default::default(),
    }
}

fn inline() -> RedoBody {
    RedoBody::Inline(Box::new(
        crate::control::wal_replication::types::RedoContent {
            redo: crate::wal::RedoRecord {
                version: 1,
                ops: Vec::new(),
                calvin_stamp: None,
                cross_shard_applied: None,
                row_sources: Vec::new(),
                publishes: Vec::new(),
                row_changes: Vec::new(),
                user_roles: Vec::new(),
                sum_targets: Vec::new(),
                pins: Default::default(),
            },
            sum_targets: Vec::new(),
            identities: Vec::new(),
            reads: Vec::new(),
            pins: Default::default(),
        },
    ))
}

#[test]
fn a_session_redo_reads_its_proposers_flag_inline() {
    assert!(entry_adds_storage(&redo_entry(inline(), true, None)).expect("classify"));
    assert!(!entry_adds_storage(&redo_entry(inline(), false, None)).expect("classify"));
}

#[test]
fn a_chunked_delete_only_redo_adds_no_storage() {
    assert!(!entry_adds_storage(&redo_entry(chunked(), false, None)).expect("classify"));
    assert!(entry_adds_storage(&redo_entry(chunked(), true, None)).expect("classify"));
}

#[test]
fn a_calvin_redo_is_exempt_whatever_its_flag() {
    let meta = crate::control::wal_replication::types::CalvinRedoMeta {
        epoch_system_ms: 1,
        reply: nodedb_physical::physical_plan::CalvinReplySpec::Count(Vec::new()),
        primary_write: true,
        user_write: true,
        returning: false,
    };
    assert!(!entry_adds_storage(&redo_entry(inline(), true, Some(meta))).expect("classify"));
}

fn chunk(index: u32) -> ReplicatedEntry {
    ReplicatedEntry::new(
        1,
        0,
        0,
        ReplicatedWrite::RedoChunk {
            stream: crate::wal::RedoStreamId::Session {
                vshard: 0,
                idempotency_key: 1,
            },
            index,
            len: 3,
            bytes: vec![1, 2, 3],
        },
    )
}

#[test]
fn a_session_redo_writes_its_database() {
    assert!(entry_writes_database(&redo_entry(inline(), false, None)).expect("classify"));
}

#[test]
fn a_calvin_redo_passed_its_submit() {
    let meta = crate::control::wal_replication::types::CalvinRedoMeta {
        epoch_system_ms: 1,
        reply: nodedb_physical::physical_plan::CalvinReplySpec::Count(Vec::new()),
        primary_write: true,
        user_write: true,
        returning: false,
    };
    assert!(!entry_writes_database(&redo_entry(inline(), true, Some(meta))).expect("classify"));
}

#[test]
fn a_redo_stream_is_judged_at_its_first_chunk() {
    assert!(entry_writes_database(&chunk(0)).expect("classify"));
    assert!(!entry_writes_database(&chunk(1)).expect("classify"));
}
