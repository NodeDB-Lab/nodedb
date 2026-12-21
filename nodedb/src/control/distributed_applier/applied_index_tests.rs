use super::*;

#[test]
fn all_success_batch_floors_at_last_index() {
    let mut prefix = AppliedPrefix::new();
    for index in 7..=10 {
        prefix.record(index, true);
    }
    assert_eq!(prefix.floor(), Some(10));
}

#[test]
fn middle_failure_floors_before_the_gap_and_never_past_it() {
    let mut prefix = AppliedPrefix::new();
    prefix.record(1, true);
    prefix.record(2, true);
    prefix.record(3, false);
    // Entry 3 never applied; 4 and 5 did. Saving 5 makes the next boot
    // resume at 6 and drops 3 forever.
    prefix.record(4, true);
    prefix.record(5, true);
    assert_eq!(prefix.floor(), Some(2));
}

#[test]
fn all_failure_batch_saves_nothing() {
    let mut prefix = AppliedPrefix::new();
    prefix.record(1, false);
    prefix.record(2, false);
    assert_eq!(prefix.floor(), None);
}

#[test]
fn leading_failure_floors_at_nothing_despite_later_success() {
    let mut prefix = AppliedPrefix::new();
    prefix.record(1, false);
    prefix.record(2, true);
    assert_eq!(prefix.floor(), None);
}

#[test]
fn empty_batch_saves_nothing() {
    assert_eq!(AppliedPrefix::new().floor(), None);
}

#[test]
fn skipped_entries_neither_advance_nor_break_the_prefix() {
    let mut prefix = AppliedPrefix::new();
    prefix.record(1, true);
    prefix.skip();
    prefix.record(3, true);
    assert_eq!(prefix.floor(), Some(3));

    // A skip after a break stays broken.
    let mut broken = AppliedPrefix::new();
    broken.record(1, true);
    broken.record(2, false);
    broken.skip();
    broken.record(4, true);
    assert_eq!(broken.floor(), Some(1));
}

#[test]
fn a_covering_snapshot_heals_a_break_at_or_below_it() {
    let mut prefix = AppliedPrefix::new();
    prefix.record(1, true);
    prefix.record(2, false);
    prefix.record(3, true);
    assert_eq!(prefix.floor(), Some(1));

    prefix.cover_through(5);
    assert_eq!(prefix.floor(), Some(5));
    prefix.record(4, false);
    assert_eq!(prefix.floor(), Some(5), "a covered entry cannot break");
    prefix.record(6, true);
    assert_eq!(prefix.floor(), Some(6));
}

#[test]
fn a_break_above_the_snapshot_still_holds_the_floor() {
    let mut prefix = AppliedPrefix::new();
    prefix.record(1, true);
    prefix.record(7, false);
    prefix.cover_through(5);
    assert_eq!(prefix.floor(), Some(5));
    prefix.record(8, true);
    assert_eq!(prefix.floor(), Some(5), "entry 7 is not durable");

    // Breaks on both sides: the one above the snapshot still holds.
    let mut split = AppliedPrefix::new();
    split.record(2, false);
    split.record(9, false);
    split.cover_through(5);
    split.record(10, true);
    assert_eq!(split.floor(), Some(5));
    split.cover_through(9);
    assert_eq!(split.floor(), Some(10), "entry 10 settled durable");
}

#[test]
fn a_lower_cover_changes_nothing() {
    let mut prefix = AppliedPrefix::new();
    prefix.cover_through(5);
    prefix.record(6, false);
    prefix.cover_through(4);
    prefix.record(7, true);
    assert_eq!(prefix.floor(), Some(5));
}
