use std::sync::Arc;

use nodedb_physical::physical_plan::meta::PassiveReadKeyId;
use nodedb_types::{DatabaseId, QualifiedCollection, Value};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::distributed_applier::propose_tracker::ProposeTracker;
use crate::control::state::SharedState;
use crate::wal::WalManager;

const VSHARD: u32 = 6;

fn pos(log_index: u64) -> AppliedPosition {
    AppliedPosition {
        group_id: 2,
        log_index,
        applied_key: 0,
        commit_hlc: 0,
        system_ordinal: None,
    }
}

fn values() -> Vec<u8> {
    let values = vec![(
        PassiveReadKeyId::kv(
            QualifiedCollection::from_stored(DatabaseId::DEFAULT, "items".to_owned()).unwrap(),
            b"k".to_vec(),
        ),
        Value::Bytes(b"v".to_vec()),
    )];
    zerompk::to_msgpack_vec(&values).expect("encode values")
}

fn state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    (
        SharedState::new(dispatcher, wal).expect("shared state"),
        dir,
    )
}

/// A read result for a txn no scheduler here holds waits in the buffer.
#[test]
fn a_result_before_the_grant_waits_in_the_buffer() {
    let (state, _dir) = state();
    let tracker = Arc::new(ProposeTracker::new());
    let ctx = ApplyContext {
        state: &state,
        tracker: &tracker,
    };
    let bytes = values();
    let outcome = forward_calvin_read_result(
        ctx,
        pos(10),
        CalvinReadResultFields {
            target_vshard: VSHARD,
            epoch: 4,
            position: 0,
            passive_vshard: 9,
            values: &bytes,
            refused: false,
        },
    );
    assert!(matches!(
        outcome,
        EntryOutcome::Applied {
            durable: true,
            result: None
        }
    ));
    forward_calvin_read_timeout(ctx, pos(11), VSHARD, 4, 0);
    assert_eq!(
        state.calvin.read_results.vshard(VSHARD).read_entries(),
        vec![(2, 10)],
        "the buffer names the read result's entry, not the timeout's"
    );
    assert_eq!(state.calvin.read_results.waiting_txns(VSHARD), 1);
    let events = state
        .calvin
        .read_results
        .vshard(VSHARD)
        .take(TxnId::new(4, 0))
        .expect("the buffered log");
    assert!(!events.stored);
    assert!(events.memory.missing(&[9].into_iter().collect()).is_empty());
    // The row holds both events: a restart reads them from it.
    let stored = barrier_store::load_log(state.credentials.catalog(), VSHARD, TxnId::new(4, 0))
        .expect("load the row");
    assert_eq!(stored, events.memory);
}

/// A barrier entry folds ahead of its turn while its lane waits, and
/// its conclusion folds it again with no change. Only the conclusion
/// counts the entry and completes its waiter.
#[test]
fn a_prefolded_entry_concludes_without_a_second_change() {
    let (state, _dir) = state();
    let tracker = Arc::new(ProposeTracker::new());
    let ctx = ApplyContext {
        state: &state,
        tracker: &tracker,
    };
    let bytes = values();
    let entry = crate::control::wal_replication::ReplicatedEntry::new(
        1,
        0,
        VSHARD,
        crate::control::wal_replication::ReplicatedWrite::CalvinReadResult {
            epoch: 5,
            position: 0,
            passive_vshard: 9,
            tenant_id: 1,
            values: bytes.clone(),
            refused: false,
        },
    );
    prefold_barrier_entry(ctx, 2, 12, &entry);
    let buffer = state.calvin.read_results.vshard(VSHARD);
    assert_eq!(buffer.waiting_txns(), 1, "the event waits before its turn");
    assert!(buffer.read_entries().is_empty(), "a prefold counts nothing");
    let stored = barrier_store::load_log(state.credentials.catalog(), VSHARD, TxnId::new(5, 0))
        .expect("load the row");
    assert!(stored.missing(&[9].into_iter().collect()).is_empty());

    let outcome = forward_calvin_read_result(
        ctx,
        pos(12),
        CalvinReadResultFields {
            target_vshard: VSHARD,
            epoch: 5,
            position: 0,
            passive_vshard: 9,
            values: &bytes,
            refused: false,
        },
    );
    assert!(matches!(
        outcome,
        EntryOutcome::Applied {
            durable: true,
            result: None
        }
    ));
    assert_eq!(buffer.read_entries(), vec![(2, 12)]);
    assert_eq!(
        barrier_store::load_log(state.credentials.catalog(), VSHARD, TxnId::new(5, 0))
            .expect("load the row"),
        stored
    );
    let events = buffer.take(TxnId::new(5, 0)).expect("buffered events");
    assert_eq!(events.memory, stored);
}

/// A refused read folds into the txn's row and buffer, ahead of the
/// lane and at the conclusion alike, and counts once. It decodes no
/// values.
#[test]
fn a_refused_read_folds_into_the_barrier_log() {
    let (state, _dir) = state();
    let tracker = Arc::new(ProposeTracker::new());
    let ctx = ApplyContext {
        state: &state,
        tracker: &tracker,
    };
    let entry = crate::control::wal_replication::ReplicatedEntry::new(
        1,
        0,
        VSHARD,
        crate::control::wal_replication::ReplicatedWrite::CalvinReadResult {
            epoch: 7,
            position: 0,
            passive_vshard: 9,
            tenant_id: 1,
            values: Vec::new(),
            refused: true,
        },
    );
    prefold_barrier_entry(ctx, 2, 14, &entry);
    let outcome = forward_calvin_read_result(
        ctx,
        pos(14),
        CalvinReadResultFields {
            target_vshard: VSHARD,
            epoch: 7,
            position: 0,
            passive_vshard: 9,
            values: &[],
            refused: true,
        },
    );
    assert!(matches!(
        outcome,
        EntryOutcome::Applied {
            durable: true,
            result: None
        }
    ));
    let stored = barrier_store::load_log(state.credentials.catalog(), VSHARD, TxnId::new(7, 0))
        .expect("load the row");
    assert_eq!(stored.event_count(), 1, "the refusal counts once");
    assert_eq!(
        stored.outcome(&[9].into_iter().collect()),
        crate::control::cluster::calvin::scheduler::BarrierOutcome::Refused
    );
}

/// A participant's sequence changes fold into the txn's row and buffer
/// as a read result does, ahead of the lane and at the conclusion
/// alike, and count once.
#[test]
fn sequence_changes_fold_into_the_barrier_log() {
    use crate::control::wal_replication::types::FrozenSequenceEffect;
    let (state, _dir) = state();
    let tracker = Arc::new(ProposeTracker::new());
    let ctx = ApplyContext {
        state: &state,
        tracker: &tracker,
    };
    let plans = vec![PlanSequenceEffects {
        plan_index: 0,
        effects: vec![FrozenSequenceEffect::Nextval {
            name: "s".into(),
            value: 7,
        }],
        refused: false,
    }];
    let entry = crate::control::wal_replication::ReplicatedEntry::new(
        1,
        0,
        VSHARD,
        crate::control::wal_replication::ReplicatedWrite::CalvinSequenceEffects {
            epoch: 6,
            position: 0,
            source_vshard: 9,
            tenant_id: 1,
            plans: plans.clone(),
        },
    );
    prefold_barrier_entry(ctx, 2, 13, &entry);
    let outcome = forward_calvin_sequence_effects(ctx, pos(13), VSHARD, (6, 0), 9, &plans);
    assert!(matches!(
        outcome,
        EntryOutcome::Applied {
            durable: true,
            result: None
        }
    ));
    let stored = barrier_store::load_log(state.credentials.catalog(), VSHARD, TxnId::new(6, 0))
        .expect("load the row");
    assert_eq!(stored.event_count(), 1, "one plan's changes count once");
    assert_eq!(
        stored.sequence_effects(0, 9),
        Some(
            [FrozenSequenceEffect::Nextval {
                name: "s".into(),
                value: 7,
            }]
            .as_slice()
        )
    );
}

/// An event for a position the vShard's ledger holds is dropped: the
/// txn finished.
#[test]
fn an_event_of_a_finished_txn_is_dropped() {
    let (state, _dir) = state();
    state
        .calvin
        .applied
        .get_or_create(VSHARD)
        .mark_terminal(4, 0);
    let tracker = Arc::new(ProposeTracker::new());
    let ctx = ApplyContext {
        state: &state,
        tracker: &tracker,
    };
    forward_calvin_read_timeout(ctx, pos(11), VSHARD, 4, 0);
    assert_eq!(state.calvin.read_results.waiting_txns(VSHARD), 0);
    assert!(
        state
            .credentials
            .catalog()
            .load_calvin_barrier_log(VSHARD, 4, 0)
            .expect("load")
            .is_none(),
        "a finished txn's event writes no row"
    );
}
