use super::*;

#[test]
fn levels_order_least_to_most_restrictive() {
    assert!(ThrottleLevel::Full < ThrottleLevel::Throttled);
    assert!(ThrottleLevel::Throttled < ThrottleLevel::Suspended);
}

#[test]
fn combination_takes_the_most_restrictive_input() {
    let memory = ThrottleLevel::from(PressureLevel::Normal);
    let queue = ThrottleLevel::from(PressureState::Suspended);
    assert_eq!(
        memory.max(queue),
        ThrottleLevel::Suspended,
        "a calm memory budget must not relax a saturated response ring"
    );
}

#[test]
fn depth_is_one_fixed_step_between_levels() {
    assert_eq!(ThrottleLevel::Full.read_depth(), SPSC_READ_DEPTH_NORMAL);
    assert_eq!(
        ThrottleLevel::Throttled.read_depth(),
        SPSC_READ_DEPTH_NORMAL / 2
    );
    assert_eq!(ThrottleLevel::Suspended.read_depth(), 1);
}

#[test]
fn only_suspended_stops_intake() {
    assert!(!ThrottleLevel::Full.suspends_reads());
    assert!(!ThrottleLevel::Throttled.suspends_reads());
    assert!(ThrottleLevel::Suspended.suspends_reads());
}

#[test]
fn index_matches_position_in_all() {
    for (i, level) in ThrottleLevel::ALL.iter().enumerate() {
        assert_eq!(level.index(), i);
    }
}

#[test]
fn warning_memory_pressure_keeps_full_intake() {
    assert_eq!(
        ThrottleLevel::from(PressureLevel::Warning),
        ThrottleLevel::Full
    );
}

#[test]
fn emergency_memory_pressure_throttles_without_suspending_intake() {
    let level = ThrottleLevel::from(PressureLevel::Emergency);
    assert_eq!(level, ThrottleLevel::Throttled);
    assert!(!level.suspends_reads());
}
