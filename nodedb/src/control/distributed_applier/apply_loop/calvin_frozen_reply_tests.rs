use std::sync::Arc;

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

fn reply(epoch: u64, payload: u8) -> CalvinFrozenReply {
    CalvinFrozenReply {
        epoch,
        position: 0,
        vshard: VSHARD,
        plans: vec![crate::control::wal_replication::types::FrozenPlanReply {
            plan_index: 0,
            payload: vec![payload],
            column_types: Vec::new(),
            sequence_effects: Vec::new(),
            rejected: None,
        }],
    }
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

/// The first copy of a txn's reply is stored. A later copy changes
/// nothing, both conclude durable, and the vShard's scheduler is woken.
#[tokio::test]
async fn the_first_copy_is_stored_and_a_later_one_changes_nothing() {
    let (state, _dir) = state();
    let tracker = Arc::new(ProposeTracker::new());
    let ctx = ApplyContext {
        state: &state,
        tracker: &tracker,
    };
    for (index, payload) in [(10, 1), (11, 2)] {
        let outcome = apply_calvin_frozen_reply(ctx, pos(index), VSHARD, &reply(4, payload));
        assert!(matches!(
            outcome,
            EntryOutcome::Applied {
                durable: true,
                result: None
            }
        ));
    }
    let stored = frozen_replies::load(state.credentials.catalog(), VSHARD, TxnId::new(4, 0))
        .expect("load")
        .expect("a stored reply");
    assert_eq!(stored, reply(4, 1));
    // The wake leaves a permit, so a wait that starts now returns.
    let woken = state.calvin.frozen_replies.vshard(VSHARD);
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(5), woken.stored())
            .await
            .is_ok(),
        "the store wakes the scheduler"
    );
}

/// A reply of a txn this replica finished is spent.
#[test]
fn a_reply_of_a_finished_txn_is_not_stored() {
    let (state, _dir) = state();
    state
        .calvin
        .applied
        .get_or_create(VSHARD)
        .mark_terminal(5, 0);
    let tracker = Arc::new(ProposeTracker::new());
    let ctx = ApplyContext {
        state: &state,
        tracker: &tracker,
    };
    apply_calvin_frozen_reply(ctx, pos(12), VSHARD, &reply(5, 1));
    assert!(
        !frozen_replies::holds(state.credentials.catalog(), VSHARD, TxnId::new(5, 0))
            .expect("holds")
    );
}
