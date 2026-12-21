use super::super::stamp::LsnRange;
use super::*;

#[test]
fn the_kept_floor_never_decreases() {
    let mut prefix = AppliedPrefix::new();
    assert_eq!(prefix.outcome_floor(), Lsn::ZERO);
    prefix.observe_outcome_floor(Lsn::new(9));
    prefix.observe_outcome_floor(Lsn::new(4));
    assert_eq!(prefix.outcome_floor(), Lsn::new(9));
    prefix.observe_outcome_floor(Lsn::new(12));
    assert_eq!(prefix.outcome_floor(), Lsn::new(12));
}

#[test]
fn applied_lsns_above_the_floor_are_stamped_and_pruned_as_it_advances() {
    let mut prefix = AppliedPrefix::new();
    prefix.observe_outcome_floor(Lsn::new(10));
    for lsn in [12, 13, 20, 8] {
        prefix.note_applied(Lsn::new(lsn));
    }
    assert_eq!(
        prefix.stamp(),
        Ok(ReplayStamp {
            prefix: 10,
            applied_above: vec![
                LsnRange { start: 12, end: 13 },
                LsnRange { start: 20, end: 20 }
            ],
        })
    );
    prefix.observe_outcome_floor(Lsn::new(15));
    assert_eq!(
        prefix.stamp(),
        Ok(ReplayStamp {
            prefix: 15,
            applied_above: vec![LsnRange { start: 20, end: 20 }],
        })
    );
    prefix.observe_outcome_floor(Lsn::new(20));
    assert_eq!(prefix.stamp(), Ok(ReplayStamp::through(20)));
}

#[test]
fn a_record_in_flight_below_an_applied_one_is_not_stamped() {
    let mut prefix = AppliedPrefix::new();
    prefix.observe_outcome_floor(Lsn::new(10));
    prefix.note_applied(Lsn::new(12));
    let stamp = prefix.stamp().expect("exact");
    assert!(!stamp.skips(11), "record 11 is still on its way");
    assert!(stamp.skips(12));
}

#[test]
fn the_set_stays_bounded_and_refuses_to_stamp_until_the_floor_passes_it() {
    let mut prefix = AppliedPrefix::new();
    // Every other LSN: no two touch, so each is its own range.
    for i in 1..=(MAX_APPLIED_RANGES as u64 + 1) {
        prefix.note_applied(Lsn::new(i * 2));
    }
    let top = (MAX_APPLIED_RANGES as u64 + 1) * 2;
    assert_eq!(prefix.applied_above.range_count(), 0, "the set is dropped");
    assert_eq!(
        prefix.stamp(),
        Err(StampUnavailable {
            floor: 0,
            dropped_through: top,
        })
    );
    prefix.note_applied(Lsn::new(top + 10));
    prefix.observe_outcome_floor(Lsn::new(top));
    assert!(
        prefix.stamp().is_err(),
        "an LSN applied after the drop is still above the floor"
    );
    prefix.observe_outcome_floor(Lsn::new(top + 10));
    assert_eq!(prefix.stamp(), Ok(ReplayStamp::through(top + 10)));
    prefix.note_applied(Lsn::new(top + 12));
    assert_eq!(prefix.applied_above.range_count(), 1, "exact again");
}

#[test]
fn seeding_after_boot_covers_every_replayed_record() {
    let mut prefix = AppliedPrefix::new();
    prefix.seed_replayed_through(Lsn::new(500));
    // Replay notes each record it applies; all are at or below the seed.
    for lsn in [3, 250, 500] {
        prefix.note_applied(Lsn::new(lsn));
    }
    assert_eq!(prefix.applied_above.range_count(), 0);
    assert_eq!(prefix.stamp(), Ok(ReplayStamp::through(500)));
    // A fresh Control Plane's floor starts low; the seed is kept.
    prefix.observe_outcome_floor(Lsn::new(0));
    prefix.note_applied(Lsn::new(502));
    assert_eq!(
        prefix.stamp().expect("exact").applied_above,
        vec![LsnRange {
            start: 502,
            end: 502
        }]
    );
}
