use super::*;

/// The shipped default of `[tuning.maintenance]
/// auto_analyze_min_mutations`, which these cases pin explicitly.
const FLOOR: u64 = 1000;

#[test]
fn basic_counting() {
    let counter = DmlCounter::new();
    counter.record_dml(4, 1, "users");
    counter.record_dml(4, 1, "users");
    counter.record_dml(4, 1, "users");
    assert!(!counter.should_analyze(4, 1, "users", 0, FLOOR));
}

#[test]
fn threshold_exceeded() {
    let counter = DmlCounter::new();
    for _ in 0..1001 {
        counter.record_dml(4, 1, "users");
    }
    assert!(counter.should_analyze(4, 1, "users", 0, FLOOR));
}

#[test]
fn percentage_threshold() {
    let counter = DmlCounter::new();
    for _ in 0..10_001 {
        counter.record_dml(4, 1, "big_table");
    }
    assert!(counter.should_analyze(4, 1, "big_table", 100_000, FLOOR));
}

#[test]
fn configured_floor_lowers_the_trigger_point() {
    let counter = DmlCounter::new();
    for _ in 0..20 {
        counter.record_dml(4, 1, "users");
    }
    assert!(!counter.should_analyze(4, 1, "users", 0, FLOOR));
    assert!(
        counter.should_analyze(4, 1, "users", 0, 20),
        "a lowered floor triggers on the same count"
    );
}

#[test]
fn configured_floor_never_beats_the_percentage() {
    let counter = DmlCounter::new();
    for _ in 0..100 {
        counter.record_dml(4, 1, "big_table");
    }
    assert!(
        !counter.should_analyze(4, 1, "big_table", 100_000, 20),
        "10% of 100_000 rows outranks a floor of 20"
    );
}

#[test]
fn reset_clears() {
    let counter = DmlCounter::new();
    for _ in 0..2000 {
        counter.record_dml(4, 1, "users");
    }
    assert!(counter.should_analyze(4, 1, "users", 0, FLOOR));
    counter.reset(4, 1, "users");
    assert!(!counter.should_analyze(4, 1, "users", 0, FLOOR));
}

#[test]
fn two_databases_count_apart() {
    let counter = DmlCounter::new();
    for _ in 0..1001 {
        counter.record_dml(4, 1, "users");
    }
    assert!(counter.should_analyze(4, 1, "users", 0, FLOOR));
    assert!(
        !counter.should_analyze(5, 1, "users", 0, FLOOR),
        "the key is scoped by database, so the sibling collection is untouched"
    );

    counter.reset(4, 1, "users");
    for _ in 0..1001 {
        counter.record_dml(5, 1, "users");
    }
    assert!(counter.should_analyze(5, 1, "users", 0, FLOOR));
    assert!(!counter.should_analyze(4, 1, "users", 0, FLOOR));
}

impl DmlCounterHandle for Arc<DmlCounter> {
    fn counter(&self) -> &DmlCounter {
        self
    }
}

fn guard_for(counter: &Arc<DmlCounter>) -> InFlightGuard<Arc<DmlCounter>> {
    InFlightGuard {
        owner: Arc::clone(counter),
        database_id: 4,
        tenant_id: 1,
        collection: "users".to_string(),
    }
}

#[test]
fn second_trigger_skips_while_in_flight() {
    let counter = DmlCounter::new();
    assert!(counter.try_begin_analyze(4, 1, "users"));
    assert!(
        !counter.try_begin_analyze(4, 1, "users"),
        "a run already holds the slot, so the second trigger skips"
    );
    assert!(counter.analyze_in_flight(4, 1, "users"));
}

#[test]
fn in_flight_slot_is_per_collection() {
    let counter = DmlCounter::new();
    assert!(counter.try_begin_analyze(4, 1, "users"));
    assert!(counter.try_begin_analyze(4, 1, "orders"));
    assert!(counter.try_begin_analyze(5, 1, "users"));
}

#[test]
fn guard_releases_after_completion() {
    let counter = Arc::new(DmlCounter::new());
    assert!(counter.try_begin_analyze(4, 1, "users"));
    {
        let _guard = guard_for(&counter);
    }
    assert!(!counter.analyze_in_flight(4, 1, "users"));
    assert!(
        counter.try_begin_analyze(4, 1, "users"),
        "the next trigger claims the released slot"
    );
}

#[test]
fn guard_releases_after_error() {
    let counter = Arc::new(DmlCounter::new());
    assert!(counter.try_begin_analyze(4, 1, "users"));

    fn failing_run(_guard: InFlightGuard<Arc<DmlCounter>>) -> Result<(), &'static str> {
        Err("ANALYZE scan failed")
    }
    assert!(failing_run(guard_for(&counter)).is_err());

    assert!(!counter.analyze_in_flight(4, 1, "users"));
    assert!(counter.try_begin_analyze(4, 1, "users"));
}

#[test]
fn guard_releases_after_panic() {
    let counter = Arc::new(DmlCounter::new());
    assert!(counter.try_begin_analyze(4, 1, "users"));

    let guard_counter = Arc::clone(&counter);
    let panicked = std::panic::catch_unwind(move || {
        let _guard = guard_for(&guard_counter);
        panic!("ANALYZE scan panicked");
    });
    assert!(panicked.is_err());
    assert!(!counter.analyze_in_flight(4, 1, "users"));
}
