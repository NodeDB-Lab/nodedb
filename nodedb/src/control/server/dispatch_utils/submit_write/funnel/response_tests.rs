use super::fold_restore_commit_hlc;

#[test]
fn a_restore_stamp_far_past_the_wall_leaves_the_clock() {
    let clock = nodedb_types::HlcClock::new();
    let before = clock.now();
    assert!(!fold_restore_commit_hlc(&clock, 17_000_000_000_000_000_000));
    assert!(
        clock.peek().wall_ns < 17_000_000_000_000_000_000,
        "the clock took a stamp that is no wall time"
    );
    assert!(clock.peek() >= before);
}

#[test]
fn a_restore_stamp_near_the_wall_moves_the_clock() {
    let clock = nodedb_types::HlcClock::new();
    let stamp = nodedb_types::wall_now_ns().saturating_add(1_000_000_000);
    assert!(fold_restore_commit_hlc(&clock, stamp));
    assert!(clock.peek().wall_ns >= stamp);
}
