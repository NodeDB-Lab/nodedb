use super::*;

const GROUP: u64 = 4;

/// A write admitted before the scheduler's table holds the fence open
/// until it lands, then until its index applies.
#[test]
fn a_write_before_the_fence_holds_it_until_its_index() {
    let tickets = Arc::new(AdmissionTickets::new());
    let write = tickets.open(7);
    let fence = tickets.start_fence(7);
    assert_eq!(tickets.fence_state(fence, GROUP), FenceState::Open);
    write.landed(GROUP, 12);
    assert_eq!(
        tickets.fence_state(fence, GROUP),
        FenceState::Through(Some(12))
    );
}

/// A write that reached its core with no log index ends at its drop.
#[test]
fn a_dropped_write_needs_no_index() {
    let tickets = Arc::new(AdmissionTickets::new());
    let write = tickets.open(7);
    let fence = tickets.start_fence(7);
    drop(write);
    assert_eq!(tickets.fence_state(fence, GROUP), FenceState::Through(None));
}

/// A write that opens its ticket after the fence does not hold it.
#[test]
fn a_write_after_the_fence_does_not_hold_it() {
    let tickets = Arc::new(AdmissionTickets::new());
    let fence = tickets.start_fence(7);
    let _later = tickets.open(7);
    assert_eq!(tickets.fence_state(fence, GROUP), FenceState::Through(None));
}

/// A write to several vShards holds the fence of each of them.
#[test]
fn a_multi_home_write_holds_every_home() {
    let tickets = Arc::new(AdmissionTickets::new());
    let write = tickets.open_many(&[3, 70]);
    let fences = [tickets.start_fence(3), tickets.start_fence(70)];
    for fence in fences {
        assert_eq!(tickets.fence_state(fence, GROUP), FenceState::Open);
    }
    write.landed(GROUP, 9);
    for fence in fences {
        assert_eq!(
            tickets.fence_state(fence, GROUP),
            FenceState::Through(Some(9))
        );
    }
}

/// The highest landing of a group fences the scheduler; another group's
/// landing does not.
#[test]
fn the_fence_waits_for_its_groups_highest_landing() {
    let tickets = Arc::new(AdmissionTickets::new());
    tickets.open(7).landed(GROUP, 30);
    tickets.open(7).landed(GROUP, 20);
    let fence = tickets.start_fence(7);
    assert_eq!(
        tickets.fence_state(fence, GROUP),
        FenceState::Through(Some(30))
    );
    assert_eq!(
        tickets.fence_state(fence, GROUP + 1),
        FenceState::Through(None)
    );
}
