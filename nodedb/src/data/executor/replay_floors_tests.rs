use super::*;
use crate::data::executor::applied_prefix::stamp::LsnRange;

#[test]
fn unset_floor_covers_nothing() {
    let floor = ReplayFloor::default();
    assert!(!floor.covers(1));
    assert!(
        !floor.covers(u64::MAX),
        "no checkpoint restored must never gate a record"
    );
}

#[test]
fn covers_is_inclusive_of_the_stamped_prefix() {
    let mut floor = ReplayFloor::default();
    floor.set(ReplayStamp::through(100));
    assert!(floor.covers(99), "below the prefix is already durable");
    assert!(floor.covers(100), "the prefix itself is already durable");
    assert!(!floor.covers(101), "above the prefix must replay");
}

#[test]
fn covers_the_applied_set_and_replays_the_gaps_in_it() {
    let mut floor = ReplayFloor::default();
    floor.set(ReplayStamp {
        prefix: 100,
        applied_above: vec![LsnRange {
            start: 103,
            end: 104,
        }],
    });
    assert!(floor.covers(103));
    assert!(floor.covers(104));
    assert!(
        !floor.covers(101),
        "a record in flight when the checkpoint was written must replay"
    );
    assert!(!floor.covers(105));
}
