use super::*;

#[test]
fn a_pass_stops_at_the_final_outcome_bound() {
    let mut recovery = Recovery::new(Lsn::new(10), Lsn::new(30));
    assert_eq!(
        recovery.next_range(Lsn::new(20)),
        Some((Lsn::new(11), Lsn::new(20)))
    );
    recovery.note_replayed(Lsn::new(20));
    assert!(!recovery.is_done());
    // The bound has not moved: nothing more is final yet.
    assert_eq!(recovery.next_range(Lsn::new(20)), None);
    assert_eq!(
        recovery.next_range(Lsn::new(99)),
        Some((Lsn::new(21), Lsn::new(30)))
    );
    recovery.note_replayed(Lsn::new(30));
    assert!(recovery.is_done());
}

#[test]
fn a_later_drop_widens_the_target() {
    let mut recovery = Recovery::new(Lsn::new(10), Lsn::new(15));
    recovery.extend(Lsn::new(12));
    recovery.note_replayed(Lsn::new(15));
    assert!(recovery.is_done());
    recovery.extend(Lsn::new(40));
    assert!(!recovery.is_done());
    assert_eq!(
        recovery.next_range(Lsn::new(40)),
        Some((Lsn::new(16), Lsn::new(40)))
    );
}

#[test]
fn a_target_at_or_below_the_prefix_is_already_done() {
    let recovery = Recovery::new(Lsn::new(10), Lsn::new(8));
    assert!(recovery.is_done());
    assert_eq!(recovery.next_range(Lsn::new(50)), None);
}
