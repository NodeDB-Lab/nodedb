use super::*;

const BOUND: Duration = Duration::from_secs(10);

fn at(start: Instant, secs: u64) -> Instant {
    start + Duration::from_secs(secs)
}

#[test]
fn no_progress_stalls_at_the_bound() {
    let start = Instant::now();
    let mut clock = StallClock::<1>::new(BOUND, start);
    clock.observe(at(start, 0), [(1, [5])]);
    clock.observe(at(start, 9), [(1, [5])]);
    assert!(!clock.stalled(at(start, 9)));
    clock.observe(at(start, 10), [(1, [5])]);
    assert!(clock.stalled(at(start, 10)));
}

#[test]
fn a_rising_measure_resets_the_clock() {
    let start = Instant::now();
    let mut clock = StallClock::<2>::new(BOUND, start);
    clock.observe(at(start, 0), [(1, [0, 3])]);
    clock.observe(at(start, 8), [(1, [0, 4])]);
    clock.observe(at(start, 16), [(1, [0, 4])]);
    assert!(!clock.stalled(at(start, 16)));
    assert!(clock.stalled(at(start, 18)));
}

#[test]
fn a_measure_that_drops_and_climbs_back_is_not_progress() {
    let start = Instant::now();
    let mut clock = StallClock::<1>::new(BOUND, start);
    clock.observe(at(start, 0), [(1, [1])]);
    clock.observe(at(start, 4), [(1, [0])]);
    clock.observe(at(start, 8), [(1, [1])]);
    assert!(clock.stalled(at(start, 10)));
}

#[test]
fn an_item_that_stops_waiting_is_progress() {
    let start = Instant::now();
    let mut clock = StallClock::<1>::new(BOUND, start);
    clock.observe(at(start, 0), [(1, [0]), (2, [0])]);
    clock.observe(at(start, 8), [(2, [0])]);
    assert!(!clock.stalled(at(start, 17)));
    assert!(clock.stalled(at(start, 18)));
}

#[test]
fn an_item_seen_for_the_first_time_is_not_progress() {
    let start = Instant::now();
    let mut clock = StallClock::<1>::new(BOUND, start);
    clock.observe(at(start, 0), [(1, [0])]);
    clock.observe(at(start, 8), [(1, [0]), (2, [9])]);
    assert!(clock.stalled(at(start, 10)));
}
