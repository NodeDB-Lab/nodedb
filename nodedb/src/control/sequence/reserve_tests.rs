use super::*;

fn def() -> StoredSequence {
    StoredSequence::new(0, 1, "s".to_string(), "owner".to_string())
}

fn called(value: i64, period: &str) -> SequenceState {
    SequenceState {
        current_value: value,
        is_called: true,
        period_key: period.to_string(),
        ..SequenceState::new(0, 1, "s".to_string(), 1, 1)
    }
}

#[test]
fn a_range_starts_after_the_rows_last_value() {
    let fresh = next_range(&def(), None, "", 10).expect("range");
    assert_eq!((fresh.next, fresh.last), (1, 10));
    let later = next_range(&def(), Some(&called(10, "")), "", 10).expect("range");
    assert_eq!((later.next, later.last), (11, 20));
}

#[test]
fn an_uncalled_row_starts_at_its_value() {
    let restarted = SequenceState::new(0, 1, "s".to_string(), 500, 1);
    let range = next_range(&def(), Some(&restarted), "", 2).expect("range");
    assert_eq!((range.next, range.last), (500, 501));
}

#[test]
fn a_range_stops_at_the_bound_and_a_later_one_refuses() {
    let mut bounded = def();
    bounded.max_value = 12;
    let range = next_range(&bounded, Some(&called(10, "")), "", 10).expect("range");
    assert_eq!((range.next, range.last), (11, 12));
    assert!(matches!(
        next_range(&bounded, Some(&called(12, "")), "", 10),
        Err(SequenceError::Exhausted { .. })
    ));
}

#[test]
fn a_cycling_sequence_wraps_at_the_bound() {
    let mut cycling = def();
    cycling.max_value = 12;
    cycling.cycle = true;
    let range = next_range(&cycling, Some(&called(12, "")), "", 3).expect("range");
    assert_eq!((range.next, range.last), (1, 3));
}

#[test]
fn a_descending_range_walks_down() {
    let mut down = def();
    down.increment = -2;
    down.min_value = -7;
    down.max_value = -1;
    down.start_value = -1;
    let range = next_range(&down, None, "", 10).expect("range");
    assert_eq!((range.next, range.last), (-1, -7));
}

#[test]
fn a_new_period_restarts_and_a_lagging_clock_keeps_the_rows_period() {
    let mut monthly = def();
    monthly.reset_scope = ResetScope::Monthly;
    let turned = next_range(&monthly, Some(&called(40, "2026-10")), "2026-11", 2).expect("r");
    assert_eq!((turned.next, turned.period_key.as_str()), (1, "2026-11"));
    let lagging = next_range(&monthly, Some(&called(40, "2026-11")), "2026-10", 2).expect("r");
    assert_eq!((lagging.next, lagging.period_key.as_str()), (41, "2026-11"));
}
