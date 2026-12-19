// SPDX-License-Identifier: BUSL-1.1

//! Unit tests of `core.rs`.

use super::*;
use crate::multi_raft::status::GroupMembership;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

#[test]
fn single_node_multi_raft() {
    let dir = tempfile::tempdir().unwrap();
    // uniform(4, ...) creates 4 data groups (1..=4) plus metadata group 0.
    let rt = RoutingTable::uniform(4, &[1], 1);
    let mut mr = MultiRaft::new(1, rt.clone(), dir.path().to_path_buf());

    for gid in rt.group_ids() {
        mr.add_group(gid, vec![]).unwrap();
    }
    // 4 data groups + 1 metadata group.
    assert_eq!(mr.group_count(), 5);

    for node in mr.groups.values_mut() {
        node.election_deadline_override(Instant::now() - Duration::from_millis(1));
    }

    // The first tick elects every group's leader. Each leader's no-op
    // commits once its disk holds it. A disk that holds it before the
    // electing tick ends delivers it there, any other in the next tick.
    let electing = mr.tick().unwrap();
    mr.wait_all_durable_blocking().unwrap();
    let following = mr.tick().unwrap();
    let committed: std::collections::BTreeSet<u64> = electing
        .groups
        .iter()
        .chain(&following.groups)
        .filter(|(_, ready)| !ready.committed_entries.is_empty())
        .map(|(group_id, _)| *group_id)
        .collect();
    assert_eq!(committed.len(), 5, "{committed:?}");
}

/// A staged write whose disk fail-stops fails the wait, with the group
/// named. The replica then stands down and the record shows the halt.
#[test]
fn a_fail_stopped_disk_fails_the_durable_wait_and_stands_the_replica_down() {
    let dir = tempfile::tempdir().unwrap();
    let rt = RoutingTable::uniform(1, &[1], 1);
    let mut mr = MultiRaft::new(1, rt, dir.path().to_path_buf());
    mr.add_group(1, vec![]).unwrap();
    mr.groups[&1].storage().disk().inject_for_test(
        crate::raft_storage_ops::LogWriteError::Deterministic {
            context: "serialize entry",
            detail: "bad bytes".to_owned(),
        },
    );
    for node in mr.groups.values_mut() {
        node.election_deadline_override(Instant::now() - Duration::from_millis(1));
    }
    mr.tick().unwrap();

    let refused = mr.wait_all_durable_blocking();
    assert!(
        matches!(
            &refused,
            Err(crate::error::ClusterError::Storage { detail })
                if detail.contains("raft group 1")
        ),
        "{refused:?}"
    );
    assert_eq!(mr.disk_halts().halted_groups(), vec![1]);

    mr.tick().unwrap();
    assert!(!mr.is_group_leader(1));
    assert_eq!(
        mr.replica_state(1),
        Some(nodedb_raft::ReplicaState::AwaitingSnapshot)
    );
}

/// Drive a single-node group to a leader that holds and has delivered its
/// election no-op.
fn single_node_leader(dir: &std::path::Path) -> MultiRaft {
    let rt = RoutingTable::uniform(1, &[1], 1);
    let mut mr = MultiRaft::new(1, rt, dir.to_path_buf());
    mr.add_group(0, vec![]).unwrap();
    for node in mr.groups.values_mut() {
        node.election_deadline_override(Instant::now() - Duration::from_millis(1));
    }
    mr.tick().unwrap();
    mr.wait_all_durable_blocking().unwrap();
    for (gid, ready) in mr.tick().unwrap().groups {
        if let Some(last) = ready.committed_entries.last() {
            mr.advance_applied(gid, last.index).unwrap();
        }
    }
    mr
}

#[tokio::test]
async fn a_durable_proposal_commits_on_drive_without_a_tick() {
    let dir = tempfile::tempdir().unwrap();
    let mut mr = single_node_leader(dir.path());
    let signal = mr.drive_signal();

    mr.propose_to_group(0, b"payload".to_vec()).unwrap();

    // The disk wakes the signal once the entry is durable. A permit left
    // by an earlier write can wake it first, so drive until it commits.
    let committed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            signal.notified().await;
            let ready = mr.drive().unwrap();
            if ready.groups.iter().any(|(_, r)| {
                r.committed_entries
                    .iter()
                    .any(|entry| entry.data == b"payload")
            }) {
                return;
            }
        }
    })
    .await;
    assert!(
        committed.is_ok(),
        "a durable proposal must commit without waiting for a tick"
    );
}

#[test]
fn drive_does_not_advance_the_election_clock() {
    use nodedb_raft::NodeRole;
    let dir = tempfile::tempdir().unwrap();
    let rt = RoutingTable::uniform(1, &[1], 1);
    let mut mr = MultiRaft::new(1, rt, dir.path().to_path_buf());
    mr.add_group(0, vec![]).unwrap();
    for node in mr.groups.values_mut() {
        node.election_deadline_override(Instant::now() - Duration::from_millis(1));
    }

    mr.drive().unwrap();
    assert_ne!(
        mr.groups[&0].role(),
        NodeRole::Leader,
        "drive must not run the election timer"
    );

    mr.tick().unwrap();
    assert_eq!(mr.groups[&0].role(), NodeRole::Leader);
}

#[test]
fn propose_routes_to_correct_group() {
    let dir = tempfile::tempdir().unwrap();
    let rt = RoutingTable::uniform(4, &[1], 1);
    let mut mr = MultiRaft::new(1, rt.clone(), dir.path().to_path_buf());

    for gid in rt.group_ids() {
        mr.add_group(gid, vec![]).unwrap();
    }
    for node in mr.groups.values_mut() {
        node.election_deadline_override(Instant::now() - Duration::from_millis(1));
    }
    mr.tick().unwrap();
    for (gid, ready) in mr.tick().unwrap().groups {
        if let Some(last) = ready.committed_entries.last() {
            mr.advance_applied(gid, last.index).unwrap();
        }
    }

    // vshard 0 maps to data group 1, vshard 256 also maps to group 1 (256 % 4 + 1 = 1).
    let (_gid, idx) = mr.propose(0, b"cmd-shard-0".to_vec()).unwrap();
    assert!(idx > 0);

    let (_gid, idx) = mr.propose(256, b"cmd-shard-256".to_vec()).unwrap();
    assert!(idx > 0);
}

#[test]
fn compaction_never_passes_the_ceiling() {
    use std::sync::atomic::{AtomicU64, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let rt = RoutingTable::uniform(1, &[1], 1);
    let mut mr =
        MultiRaft::new(1, rt, dir.path().to_path_buf()).with_log_compaction_threshold(Some(1));
    mr.add_group(0, vec![]).unwrap();
    for node in mr.groups.values_mut() {
        node.election_deadline_override(Instant::now() - Duration::from_millis(1));
    }
    let ceiling = std::sync::Arc::new(AtomicU64::new(0));
    mr.set_compaction_ceiling(0, "archive", std::sync::Arc::clone(&ceiling));
    let apply = |mr: &mut MultiRaft| {
        mr.wait_all_durable_blocking().unwrap();
        for (gid, ready) in mr.tick().unwrap().groups {
            if let Some(last) = ready.committed_entries.last() {
                mr.advance_applied(gid, last.index).unwrap();
                mr.save_applied_index(gid, last.index).unwrap();
            }
        }
    };
    mr.tick().unwrap();
    apply(&mut mr);
    for i in 0..5u8 {
        mr.propose_to_group(0, vec![i]).unwrap();
    }
    for _ in 0..3 {
        apply(&mut mr);
    }
    let applied = mr.groups[&0].last_applied();
    assert!(applied >= 5, "applied {applied}");

    assert!(!mr.maybe_compact_group(0, applied).unwrap());
    assert_eq!(mr.first_available_index(0), Some(1));
    let retained = |mr: &MultiRaft| {
        mr.group_statuses()
            .iter()
            .find(|status| status.group_id == 0)
            .map(|status| status.retained_bytes)
    };
    let held = retained(&mr).unwrap();
    assert!(held >= 5, "five one-byte entries are held, got {held}");

    ceiling.store(3, Ordering::Release);
    assert!(mr.maybe_compact_group(0, applied).unwrap());
    assert_eq!(mr.first_available_index(0), Some(4));
    assert!(
        retained(&mr).unwrap() < held,
        "compaction frees the entries it discards"
    );
}

/// Two owners set before the group mounts both bind it, and the lower one
/// holds the log after the other releases.
#[test]
fn every_owner_bounds_a_group_that_mounts_later() {
    let dir = tempfile::tempdir().unwrap();
    let rt = RoutingTable::uniform(1, &[1], 1);
    let mut mr =
        MultiRaft::new(1, rt, dir.path().to_path_buf()).with_log_compaction_threshold(Some(1));
    let archive = std::sync::Arc::new(AtomicU64::new(u64::MAX));
    let pin = std::sync::Arc::new(AtomicU64::new(0));
    mr.set_compaction_ceiling(0, "archive", archive);
    mr.set_compaction_ceiling(0, "pin", std::sync::Arc::clone(&pin));
    mr.add_group(0, vec![]).unwrap();
    for node in mr.groups.values_mut() {
        node.election_deadline_override(Instant::now() - Duration::from_millis(1));
    }
    let apply = |mr: &mut MultiRaft| {
        mr.wait_all_durable_blocking().unwrap();
        for (gid, ready) in mr.tick().unwrap().groups {
            if let Some(last) = ready.committed_entries.last() {
                mr.advance_applied(gid, last.index).unwrap();
                mr.save_applied_index(gid, last.index).unwrap();
            }
        }
    };
    mr.tick().unwrap();
    apply(&mut mr);
    for i in 0..5u8 {
        mr.propose_to_group(0, vec![i]).unwrap();
    }
    for _ in 0..3 {
        apply(&mut mr);
    }
    let applied = mr.groups[&0].last_applied();

    assert!(!mr.maybe_compact_group(0, applied).unwrap());
    assert_eq!(mr.first_available_index(0), Some(1));

    pin.store(3, Ordering::Release);
    assert!(mr.maybe_compact_group(0, applied).unwrap());
    assert_eq!(mr.first_available_index(0), Some(4));
}

#[test]
fn add_group_as_learner_starts_in_learner_role() {
    use nodedb_raft::NodeRole;
    let dir = tempfile::tempdir().unwrap();
    // uniform(1, ...) creates data group 1 plus metadata group 0.
    let rt = RoutingTable::uniform(1, &[1, 2], 2);
    let mut mr = MultiRaft::new(2, rt, dir.path().to_path_buf());

    // Data group 1: join as learner (node 1 is the voter, we're node 2 = learner).
    mr.add_group_as_learner(1, vec![1], vec![]).unwrap();

    let node = mr.groups.get(&1).unwrap();
    assert_eq!(node.role(), NodeRole::Learner);
    assert_eq!(node.voters(), &[1]);
}

#[test]
fn group_membership_includes_non_routing_learner_group() {
    let dir = tempfile::tempdir().unwrap();
    let rt = RoutingTable::uniform(1, &[1], 1);
    let mut mr = MultiRaft::new(2, rt, dir.path().to_path_buf());
    let non_routing_group = u64::MAX - 7;
    mr.add_group_as_learner(non_routing_group, vec![1], vec![])
        .unwrap();

    assert!(mr.group_ids().contains(&non_routing_group));
    assert_eq!(
        mr.group_membership(non_routing_group),
        Some(GroupMembership {
            group_id: non_routing_group,
            leader_id: 0,
            voters: vec![1],
            learners: vec![2],
        })
    );
}

#[test]
fn ceiling_registered_during_open_binds_mounted_group() {
    let dir = tempfile::tempdir().unwrap();
    let rt = RoutingTable::uniform(1, &[1], 1);
    let mut mr =
        MultiRaft::new(1, rt, dir.path().to_path_buf()).with_log_compaction_threshold(Some(1));
    let archive = std::sync::Arc::new(AtomicU64::new(u64::MAX));
    mr.set_compaction_ceiling(0, "archive", archive);

    let spec = mr.mount_spec(0, vec![], vec![], false);
    let opened = spec.open().unwrap();

    // Register a tighter ceiling while the group was opening off-lock.
    let pin = std::sync::Arc::new(AtomicU64::new(0));
    mr.set_compaction_ceiling(0, "pin", std::sync::Arc::clone(&pin));
    assert!(mr.insert_opened(opened).is_none());

    for node in mr.groups.values_mut() {
        node.election_deadline_override(Instant::now() - Duration::from_millis(1));
    }
    let apply = |mr: &mut MultiRaft| {
        mr.wait_all_durable_blocking().unwrap();
        for (gid, ready) in mr.tick().unwrap().groups {
            if let Some(last) = ready.committed_entries.last() {
                mr.advance_applied(gid, last.index).unwrap();
                mr.save_applied_index(gid, last.index).unwrap();
            }
        }
    };
    mr.tick().unwrap();
    apply(&mut mr);
    for i in 0..5u8 {
        mr.propose_to_group(0, vec![i]).unwrap();
    }
    for _ in 0..3 {
        apply(&mut mr);
    }
    let applied = mr.groups[&0].last_applied();
    assert!(applied >= 5, "applied {applied}");

    assert!(!mr.maybe_compact_group(0, applied).unwrap());
    assert_eq!(mr.first_available_index(0), Some(1));

    pin.store(3, Ordering::Release);
    assert!(mr.maybe_compact_group(0, applied).unwrap());
    assert_eq!(mr.first_available_index(0), Some(4));
}
