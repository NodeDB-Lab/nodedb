use super::*;
use crate::control::security::catalog::sequence_types::StoredSequence;

fn make_handle(start: i64, inc: i64, min: i64, max: i64, cycle: bool) -> SequenceHandle {
    let mut def = StoredSequence::new(4, 1, "test".into(), "admin".into());
    def.start_value = start;
    def.increment = inc;
    def.min_value = min;
    def.max_value = max;
    def.cycle = cycle;
    SequenceHandle::new(def, None)
}

#[test]
fn basic_nextval() {
    let h = make_handle(1, 1, 1, 100, false);
    assert_eq!(h.nextval().unwrap(), 1);
    assert_eq!(h.nextval().unwrap(), 2);
    assert_eq!(h.nextval().unwrap(), 3);
}

#[test]
fn restarted_state_survives_a_reload() {
    use crate::control::security::catalog::sequence_types::SequenceState;
    let mut def = StoredSequence::new(4, 1, "test".into(), "admin".into());
    def.increment = 5;
    let restarted = SequenceState::new(4, 1, "test".into(), 100, def.epoch);
    let h = SequenceHandle::new(def.clone(), Some(restarted));
    assert_eq!(h.persisted_value(), 100);
    assert_eq!(h.nextval().unwrap(), 100);

    let persisted = SequenceState {
        current_value: h.persisted_value(),
        is_called: h.is_called(),
        ..SequenceState::new(4, 1, "test".into(), 0, def.epoch)
    };
    let reloaded = SequenceHandle::new(def, Some(persisted));
    assert_eq!(reloaded.nextval().unwrap(), 105);
}

#[test]
fn currval_before_nextval() {
    let h = make_handle(1, 1, 1, 100, false);
    assert!(h.currval().is_err());
}

#[test]
fn currval_after_nextval() {
    let h = make_handle(1, 1, 1, 100, false);
    h.nextval().unwrap();
    assert_eq!(h.currval().unwrap(), 1);
    h.nextval().unwrap();
    assert_eq!(h.currval().unwrap(), 2);
}

#[test]
fn exhausted_no_cycle() {
    let h = make_handle(1, 1, 1, 3, false);
    assert_eq!(h.nextval().unwrap(), 1);
    assert_eq!(h.nextval().unwrap(), 2);
    assert_eq!(h.nextval().unwrap(), 3);
    assert!(h.nextval().is_err());
}

#[test]
fn cycle_wraps_around() {
    let h = make_handle(1, 1, 1, 3, true);
    assert_eq!(h.nextval().unwrap(), 1);
    assert_eq!(h.nextval().unwrap(), 2);
    assert_eq!(h.nextval().unwrap(), 3);
    assert_eq!(h.nextval().unwrap(), 1); // wraps
}

#[test]
fn descending_sequence() {
    let h = make_handle(10, -1, 8, 10, false);
    assert_eq!(h.nextval().unwrap(), 10);
    assert_eq!(h.nextval().unwrap(), 9);
    assert_eq!(h.nextval().unwrap(), 8);
    assert!(h.nextval().is_err());
}

#[test]
fn setval_in_range() {
    let h = make_handle(1, 1, 1, 100, false);
    assert_eq!(h.setval(50).unwrap(), 50);
    assert_eq!(h.currval().unwrap(), 50);
    assert_eq!(h.nextval().unwrap(), 51);
}

#[test]
fn restart_at_makes_the_restart_value_the_next_value() {
    let h = make_handle(1, 1, 1, 100, false);
    assert_eq!(h.nextval().unwrap(), 1);
    assert_eq!(h.nextval().unwrap(), 2);
    h.restart_at(1).unwrap();
    assert!(!h.is_called());
    assert_eq!(h.nextval().unwrap(), 1);
    h.restart_at(40).unwrap();
    assert_eq!(h.nextval().unwrap(), 40);
    assert!(h.restart_at(101).is_err());
}

#[test]
fn setval_out_of_range() {
    let h = make_handle(1, 1, 1, 100, false);
    assert!(h.setval(101).is_err());
    assert!(h.setval(0).is_err());
}

#[test]
fn increment_by_10() {
    let h = make_handle(10, 10, 1, 100, false);
    assert_eq!(h.nextval().unwrap(), 10);
    assert_eq!(h.nextval().unwrap(), 20);
    assert_eq!(h.nextval().unwrap(), 30);
}
