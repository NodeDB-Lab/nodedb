use std::sync::Arc;

use nodedb_physical::physical_plan::RedoOrigin;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::state::SharedState;
use crate::control::wal_replication::decode::{DecodedTransactionRedo, decode_transaction_redo};
use crate::control::wal_replication::types::{RedoBody, ReplicatedEventSource};
use crate::wal::WalManager;

const GROUP: u64 = 4;

fn plain_final() -> FinalEntry {
    FinalEntry {
        incarnations: Vec::new(),
        mirror_database: None,
    }
}

fn stream() -> RedoStreamId {
    RedoStreamId::Session {
        vshard: 2,
        idempotency_key: 77,
    }
}

fn pos(group_id: u64, log_index: u64) -> AppliedPosition {
    AppliedPosition {
        group_id,
        log_index,
        applied_key: 1_000 + log_index,
        commit_hlc: 0,
        system_ordinal: None,
    }
}

fn chunk_entry(index: u32, bytes: &[u8]) -> ReplicatedEntry {
    ReplicatedEntry::new(
        1,
        0,
        2,
        ReplicatedWrite::RedoChunk {
            stream: stream(),
            index,
            len: 4,
            bytes: bytes.to_vec(),
        },
    )
}

fn final_entry() -> ChunkedRedo {
    let write = ReplicatedWrite::TransactionRedo {
        body: RedoBody::Chunked {
            stream: stream(),
            count: 2,
            len: 4,
            keys: Default::default(),
        },
        collections: Vec::new(),
        event_source: ReplicatedEventSource::User,
        origin: RedoOrigin::Commit,
        calvin: None,
        snapshot_ordinal: None,
        adds_storage: false,
    };
    match decode_transaction_redo(&write).expect("decode") {
        DecodedTransactionRedo::Chunked(chunked) => *chunked,
        DecodedTransactionRedo::Inline(_) => panic!("a chunked body decodes chunked"),
    }
}

fn target() -> RedoTarget {
    RedoTarget {
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        vshard_id: VShardId::new(2),
        system_ordinal: None,
    }
}

async fn apply_chunk(ctx: ApplyContext<'_>, pos: AppliedPosition, index: u32) -> EntryOutcome {
    let Prepared::Exclusive(apply) = prepare_stream_entry(ctx, pos, 3, chunk_entry(index, b"ab"))
    else {
        panic!("a chunk entry applies exclusive");
    };
    apply.await.outcome
}

fn holds(outcome: &EntryOutcome) -> bool {
    matches!(
        outcome,
        EntryOutcome::Held {
            reason: HoldReason::BodyMissing
        }
    )
}

/// This node applied a stream's first chunk, left the group, and
/// mounted it again on the group's old log. The next chunk and the
/// final entry refuse here while every other replica installs the
/// redo. Each holds the group's lane instead of passing.
#[tokio::test]
async fn a_final_entry_of_a_stream_this_replica_dropped_holds_the_apply() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    let tracker = Arc::new(ProposeTracker::new());
    let ctx = ApplyContext {
        state: &state,
        tracker: &tracker,
    };

    let first = apply_chunk(ctx, pos(GROUP, 10), 0).await;
    assert!(matches!(first, EntryOutcome::Applied { durable: true, .. }));
    state
        .redo_chunks
        .drop_unhosted_groups(|_| false, state.credentials.catalog())
        .expect("leave the group");
    assert!(state.redo_chunks.owes_snapshot(GROUP));

    let second = apply_chunk(ctx, pos(GROUP, 11), 1).await;
    assert!(holds(&second), "the dropped stream's next chunk holds");

    let Prepared::Concluded(last) =
        prepare_chunked_final(ctx, pos(GROUP, 12), target(), final_entry(), plain_final())
    else {
        panic!("a final entry with no stream concludes at prepare");
    };
    assert!(holds(&last), "the dropped stream's final entry holds");
}

/// In a group that owes no snapshot, every replica refuses a final entry
/// with no stream alike, and the refusal passes the entry.
#[tokio::test]
async fn a_final_entry_with_no_stream_passes_in_a_group_that_owes_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    let tracker = Arc::new(ProposeTracker::new());
    let ctx = ApplyContext {
        state: &state,
        tracker: &tracker,
    };

    let Prepared::Concluded(outcome) =
        prepare_chunked_final(ctx, pos(GROUP, 12), target(), final_entry(), plain_final())
    else {
        panic!("a final entry with no stream concludes at prepare");
    };
    assert!(matches!(
        outcome,
        EntryOutcome::Applied {
            durable: true,
            result: Some(_)
        }
    ));
}
