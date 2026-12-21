use super::*;

fn reloaded(emitted: &[u64]) -> ApplyProgress {
    let mut progress = ApplyProgress::new();
    progress.install_reload(emitted);
    progress
}

#[test]
fn a_fresh_cache_needs_a_reload_before_it_is_caught_up() {
    let progress = ApplyProgress::new();
    assert!(!progress.caught_up(&[]));
    assert!(progress.needs_reload_for(&[]));
    assert!(reloaded(&[0]).caught_up(&[0]));
}

#[test]
fn contiguous_events_advance_the_core() {
    let mut progress = reloaded(&[0, 0]);
    progress.note_consumed(1, 1);
    progress.note_consumed(1, 2);
    assert!(progress.caught_up(&[0, 2]));
    assert!(!progress.caught_up(&[0, 3]));
    assert!(!progress.needs_reload_for(&[0, 3]));
}

#[test]
fn a_dropped_event_holds_the_core_until_a_reload() {
    let mut progress = reloaded(&[0]);
    progress.note_consumed(0, 1);
    progress.note_consumed(0, 3);
    progress.note_consumed(0, 4);
    assert!(!progress.caught_up(&[4]));
    assert!(progress.needs_reload_for(&[4]));
    // A target the core reached before the gap needs nothing.
    assert!(!progress.needs_reload_for(&[1]));

    progress.install_reload(&[4]);
    assert!(progress.caught_up(&[4]));
    assert!(progress.covered_by_reload(0, 3));
    assert!(!progress.covered_by_reload(0, 5));
    progress.note_consumed(0, 5);
    assert!(progress.caught_up(&[5]));
}

#[test]
fn a_tree_change_requires_a_new_reload() {
    let mut progress = reloaded(&[2]);
    progress.mark_reload_needed();
    assert!(!progress.caught_up(&[2]));
    assert!(progress.needs_reload_for(&[2]));
}

#[test]
fn a_lost_event_makes_the_cache_stale_until_a_reload() {
    let mut progress = reloaded(&[0]);
    assert!(!progress.is_stale());
    progress.note_consumed(0, 2);
    assert!(progress.is_stale());
    progress.install_reload(&[2]);
    assert!(!progress.is_stale());
}
