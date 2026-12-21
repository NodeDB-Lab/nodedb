use super::*;

#[test]
fn transition_moves_the_gauge_and_bumps_the_counter() {
    let m = ThrottleMetrics::new();
    m.record_transition(None, ThrottleLevel::Full);
    m.record_transition(Some(ThrottleLevel::Full), ThrottleLevel::Throttled);

    assert_eq!(m.cores_at(ThrottleLevel::Full), 0);
    assert_eq!(m.cores_at(ThrottleLevel::Throttled), 1);
    assert_eq!(m.transitions_into(ThrottleLevel::Throttled), 1);
}

#[test]
fn gauge_sums_to_the_core_count() {
    let m = ThrottleMetrics::new();
    for _ in 0..4 {
        m.record_transition(None, ThrottleLevel::Full);
    }
    m.record_transition(Some(ThrottleLevel::Full), ThrottleLevel::Suspended);

    let total: u64 = ThrottleLevel::ALL.iter().map(|l| m.cores_at(*l)).sum();
    assert_eq!(total, 4, "every core is counted at exactly one level");
}

#[test]
fn departure_removes_the_core_from_the_gauge() {
    let m = ThrottleMetrics::new();
    m.record_transition(None, ThrottleLevel::Throttled);
    m.record_departure(ThrottleLevel::Throttled);

    assert_eq!(m.cores_at(ThrottleLevel::Throttled), 0);
}

#[test]
fn prometheus_renders_every_level() {
    let m = ThrottleMetrics::new();
    m.record_transition(None, ThrottleLevel::Suspended);
    let mut out = String::new();
    m.write_prometheus(&mut out);

    assert!(out.contains(r#"nodedb_spsc_throttle_cores{level="suspended"} 1"#));
    assert!(out.contains(r#"nodedb_spsc_throttle_cores{level="full"} 0"#));
    assert!(out.contains(r#"nodedb_spsc_throttle_transitions_total{level="suspended"} 1"#));
}
