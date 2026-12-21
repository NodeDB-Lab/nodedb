use std::time::Duration;

use super::{GroupPlacement, TaskGroup, TaskPlacement, fold_task_groups, placement_for_group};
use crate::types::ReadConsistency;

const LEADER: u64 = 1;
const ME: u64 = 1;
const OTHER: u64 = 2;
const NO_LEADER: u64 = 0;

fn bounded() -> ReadConsistency {
    ReadConsistency::BoundedStaleness(Duration::from_secs(5))
}

#[test]
fn write_runs_locally_when_no_leader_is_known() {
    let placement = placement_for_group(NO_LEADER, ME, true, ReadConsistency::Strong, false, false);
    assert_eq!(placement, GroupPlacement::Local);
}

#[test]
fn eventual_read_always_runs_locally() {
    let placement = placement_for_group(
        NO_LEADER,
        ME,
        false,
        ReadConsistency::Eventual,
        false,
        false,
    );
    assert_eq!(placement, GroupPlacement::Local);
}

#[test]
fn fresh_bounded_staleness_replica_runs_locally() {
    let placement = placement_for_group(OTHER, ME, true, bounded(), false, true);
    assert_eq!(placement, GroupPlacement::Local);
}

#[test]
fn stale_bounded_staleness_replica_forwards_to_known_leader() {
    let placement = placement_for_group(OTHER, ME, true, bounded(), false, false);
    assert_eq!(placement, GroupPlacement::RemoteLeader { leader: OTHER });
}

#[test]
fn stale_bounded_staleness_replica_waits_for_unknown_leader() {
    let placement = placement_for_group(NO_LEADER, ME, true, bounded(), false, false);
    assert_eq!(placement, GroupPlacement::NoLeader);
}

#[test]
fn strong_read_waits_for_unknown_leader() {
    let placement = placement_for_group(NO_LEADER, ME, true, ReadConsistency::Strong, true, false);
    assert_eq!(placement, GroupPlacement::NoLeader);
}

#[test]
fn confirmed_local_leader_is_used_when_leadership_needs_proof() {
    let placement = placement_for_group(LEADER, ME, true, ReadConsistency::Strong, true, false);
    assert_eq!(placement, GroupPlacement::LocalLeader);
}

const THIRD: u64 = 3;

fn led_here() -> TaskGroup {
    TaskGroup::Placed {
        placement: GroupPlacement::LocalLeader,
        hosts_replica: true,
    }
}

fn led_by(leader: u64, hosts_replica: bool) -> TaskGroup {
    TaskGroup::Placed {
        placement: GroupPlacement::RemoteLeader { leader },
        hosts_replica,
    }
}

/// Every input a strong read can produce: no combination of leader,
/// membership and freshness serves it here without proof.
#[test]
fn a_strong_read_never_places_a_group_locally() {
    for leader in [NO_LEADER, ME, OTHER] {
        for is_member in [false, true] {
            for fresh in [false, true] {
                let placement = placement_for_group(
                    leader,
                    ME,
                    is_member,
                    ReadConsistency::Strong,
                    true,
                    fresh,
                );
                assert_ne!(placement, GroupPlacement::Local);
            }
        }
    }
}

#[test]
fn a_strong_read_over_mixed_leaders_confirms_every_group() {
    let placement = fold_task_groups([led_here(), led_by(OTHER, true)], true);
    assert_eq!(placement, TaskPlacement::LocalConfirmed);
}

#[test]
fn a_strong_read_over_several_remote_leaders_confirms_every_group() {
    let placement = fold_task_groups([led_by(OTHER, true), led_by(THIRD, true)], true);
    assert_eq!(placement, TaskPlacement::LocalConfirmed);
}

#[test]
fn a_strong_read_over_a_group_with_no_replica_here_is_refused() {
    let mixed = fold_task_groups([led_here(), led_by(OTHER, false)], true);
    assert_eq!(mixed, TaskPlacement::Unconfirmable);
    let fan_out = fold_task_groups([led_by(OTHER, true), led_by(THIRD, false)], true);
    assert_eq!(fan_out, TaskPlacement::Unconfirmable);
}

#[test]
fn a_strong_read_over_an_unmapped_vshard_is_refused() {
    let placement = fold_task_groups([led_here(), TaskGroup::Unmapped], true);
    assert_eq!(placement, TaskPlacement::NoLeader);
}

#[test]
fn a_strong_read_led_by_one_remote_node_forwards() {
    let placement = fold_task_groups([led_by(OTHER, false), led_by(OTHER, false)], true);
    assert_eq!(placement, TaskPlacement::Gateway);
}

/// A write proves leadership through its proposal, so a mixed or
/// unmapped set still runs here.
#[test]
fn a_write_over_mixed_leaders_runs_locally() {
    let write = |groups: Vec<TaskGroup>| fold_task_groups(groups, false);
    let local = TaskGroup::Placed {
        placement: GroupPlacement::Local,
        hosts_replica: true,
    };
    assert_eq!(
        write(vec![local, led_by(OTHER, false)]),
        TaskPlacement::Local
    );
    assert_eq!(
        write(vec![led_by(OTHER, false), led_by(THIRD, false)]),
        TaskPlacement::Local
    );
    assert_eq!(write(vec![TaskGroup::Unmapped]), TaskPlacement::Local);
}

#[test]
fn a_later_task_with_no_leader_is_not_hidden_by_a_local_one() {
    let local = || TaskGroup::Placed {
        placement: GroupPlacement::Local,
        hosts_replica: true,
    };
    let none = || TaskGroup::Placed {
        placement: GroupPlacement::NoLeader,
        hosts_replica: false,
    };
    for first in [local(), TaskGroup::Unmapped] {
        let placement = fold_task_groups([first, none()], false);
        assert_eq!(placement, TaskPlacement::NoLeader);
    }
    assert_eq!(fold_task_groups([local()], false), TaskPlacement::Local);
}
