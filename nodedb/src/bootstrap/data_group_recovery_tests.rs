use super::*;

fn progress(
    leader_id: u64,
    commit_index: u64,
    last_log_index: u64,
    host_applied: u64,
) -> GroupProgress {
    GroupProgress {
        leader_id,
        commit_index,
        last_log_index,
        host_applied,
        replica_state: ReplicaState::Whole,
    }
}

fn status(
    group_id: u64,
    raft_applied: u64,
    replica_state: ReplicaState,
) -> nodedb_cluster::GroupStatus {
    nodedb_cluster::GroupStatus {
        group_id,
        role: "Leader".into(),
        leader_id: 1,
        term: 2,
        commit_index: 12,
        last_applied: raft_applied,
        last_log_index: 12,
        snapshot_index: 0,
        retained_bytes: 0,
        replica_state,
        member_count: 1,
        learner_count: 0,
        vshard_count: 1,
    }
}

#[test]
fn metadata_and_sequencer_groups_are_not_data_groups() {
    assert!(!is_data_group(nodedb_cluster::METADATA_GROUP_ID));
    assert!(!is_data_group(nodedb_cluster::calvin::SEQUENCER_GROUP_ID));
}

#[test]
fn ordinary_group_ids_are_data_groups() {
    assert!(is_data_group(1));
    assert!(is_data_group(4_294_967_295));
}

#[test]
fn leaderless_group_waits_for_election() {
    assert_eq!(
        group_recovery(progress(0, 0, 0, 0)),
        GroupRecovery::Pending(GroupWait::NoLeader)
    );
    assert_eq!(
        group_recovery(progress(0, 9, 9, 9)),
        GroupRecovery::Pending(GroupWait::NoLeader)
    );
}

#[test]
fn empty_log_is_recovered_once_leader_exists() {
    assert_eq!(
        group_recovery(progress(1, 0, 0, 0)),
        GroupRecovery::Replayed
    );
}

/// The window this gate exists to close: a restart resets the volatile
/// `commit_index` to 0, and Raft publishes `leader_id` before the new leader
/// commits the no-op that carries the retained log forward. A group with a
/// durable log must NOT be reported recovered here.
#[test]
fn fresh_leader_with_uncommitted_retained_log_waits() {
    assert_eq!(
        group_recovery(progress(1, 0, 12, 0)),
        GroupRecovery::Pending(GroupWait::LogUncommitted {
            commit_index: 0,
            last_log_index: 12,
        })
    );
}

#[test]
fn partially_committed_retained_log_waits() {
    assert_eq!(
        group_recovery(progress(1, 5, 12, 5)),
        GroupRecovery::Pending(GroupWait::LogUncommitted {
            commit_index: 5,
            last_log_index: 12,
        })
    );
}

#[test]
fn committed_but_unapplied_log_waits() {
    assert_eq!(
        group_recovery(progress(1, 12, 12, 4)),
        GroupRecovery::Pending(GroupWait::ReplayLagging {
            commit_index: 12,
            host_applied: 4,
        })
    );
}

/// Raft hands every entry to the apply loop, so its `last_applied` reaches
/// `commit_index` while replay still runs. The host watermark below it
/// holds the gate.
#[test]
fn a_handed_off_log_waits_for_the_host_watermark() {
    let view = gate_view(vec![status(4, 12, ReplicaState::Whole)], |_| 7);
    assert!(view.awaiting_snapshot.is_empty());
    assert_eq!(view.pending.len(), 1);
    assert_eq!(
        view.pending[0].wait,
        GroupWait::ReplayLagging {
            commit_index: 12,
            host_applied: 7,
        }
    );
}

/// The host watermark at `commit_index` opens the gate, the election no-op
/// included: it concludes on the apply loop like any entry.
#[test]
fn a_host_watermark_at_the_commit_index_is_recovered() {
    let view = gate_view(vec![status(4, 12, ReplicaState::Whole)], |_| 12);
    assert!(view.pending.is_empty());
    assert!(view.awaiting_snapshot.is_empty());
    assert_eq!(
        group_recovery(progress(1, 1, 1, 1)),
        GroupRecovery::Replayed
    );
    assert_eq!(
        group_recovery(progress(1, 12, 12, 13)),
        GroupRecovery::Replayed
    );
}

/// A replica that awaits a snapshot install applies nothing until one
/// installs. It does not hold startup, even with no leader, and is
/// reported apart.
#[test]
fn a_group_awaiting_a_snapshot_does_not_hold_startup() {
    let awaiting = GroupProgress {
        replica_state: ReplicaState::AwaitingSnapshot,
        ..progress(0, 0, 12, 3)
    };
    assert_eq!(group_recovery(awaiting), GroupRecovery::AwaitingSnapshot);

    let view = gate_view(
        vec![
            status(4, 12, ReplicaState::AwaitingSnapshot),
            status(5, 12, ReplicaState::Whole),
        ],
        |group_id| if group_id == 4 { 3 } else { 12 },
    );
    assert!(view.pending.is_empty());
    assert_eq!(view.awaiting_snapshot, vec![4]);
}

/// A replica that only wants a snapshot keeps its data whole and can
/// lead, so it holds startup like any other group until it replays.
#[test]
fn a_group_wanting_a_snapshot_still_replays() {
    let wanting = GroupProgress {
        replica_state: ReplicaState::WantsSnapshot,
        ..progress(1, 12, 12, 4)
    };
    assert_eq!(
        group_recovery(wanting),
        GroupRecovery::Pending(GroupWait::ReplayLagging {
            commit_index: 12,
            host_applied: 4,
        })
    );
}
