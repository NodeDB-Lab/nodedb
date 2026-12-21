use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::wal::WalManager;

/// A live leader that is neither this node nor the routing hint.
const LIVE_LEADER: u64 = 7;

fn status(group_id: u64) -> GroupStatus {
    GroupStatus {
        group_id,
        role: "Follower".into(),
        leader_id: LIVE_LEADER,
        term: 1,
        commit_index: 0,
        last_applied: 0,
        last_log_index: 0,
        snapshot_index: 0,
        retained_bytes: 0,
        replica_state: nodedb_raft::ReplicaState::Whole,
        member_count: 2,
        learner_count: 0,
        vshard_count: 0,
    }
}

/// Resolution takes the Raft status before the routing guard.
///
/// Production Raft status locks `MultiRaft`, which re-reads routing under that lock.
/// A caller that holds a routing read guard there deadlocks once a writer queues.
/// The fake status source stands in for `MultiRaft`. It probes the routing lock with
/// `try_write`, which fails while any read guard is held. A probe that fails proves
/// the caller held a routing guard across the status call.
#[test]
fn raft_status_is_taken_with_no_routing_guard_held() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("live.wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    let mut state = SharedState::new(dispatcher, wal).expect("shared state");
    let routing = Arc::new(RwLock::new(RoutingTable::uniform(2, &[1, 2], 2)));
    Arc::get_mut(&mut state)
        .expect("sole owner of fresh state")
        .cluster_routing = Some(Arc::clone(&routing));
    let vshard_id = 0;
    let group_id = routing
        .read()
        .expect("routing lock")
        .group_for_vshard(vshard_id)
        .expect("the vShard has a group");

    let held_guard = Arc::new(AtomicBool::new(false));
    let probe_routing = Arc::clone(&routing);
    let probe_held = Arc::clone(&held_guard);
    let status_fn: Arc<dyn Fn() -> Vec<GroupStatus> + Send + Sync> = Arc::new(move || {
        if probe_routing.try_write().is_err() {
            probe_held.store(true, Ordering::SeqCst);
        }
        vec![status(group_id)]
    });
    assert!(state.raft_status_fn.set(status_fn).is_ok());

    let decision = resolve_live_decision(&state, vshard_id);
    assert!(
        !held_guard.load(Ordering::SeqCst),
        "the Raft status was read under a routing guard"
    );
    assert!(
        matches!(decision, RouteDecision::Remote { node_id, .. } if node_id == LIVE_LEADER),
        "live leadership routes the vShard: {decision:?}"
    );

    let live = LiveLeaders::snapshot(&state);
    assert!(!held_guard.load(Ordering::SeqCst));
    assert_eq!(live.leader_of(group_id), LIVE_LEADER);
}
