use super::*;

fn keys(names: &[&str]) -> Vec<String> {
    names.iter().map(|n| n.to_string()).collect()
}

#[test]
fn a_key_stays_pinned_until_its_last_base_unpins() {
    let mut pins = ColdPins::default();
    pins.pin("snap-1", keys(&["a", "b"]));
    pins.pin("snap-2", keys(&["b"]));
    pins.unpin("snap-1");
    assert!(!pins.is_pinned("a"));
    assert!(pins.is_pinned("b"));
    pins.unpin("snap-2");
    assert!(pins.is_empty());
}

#[test]
fn a_pending_base_keeps_its_keys_through_the_rename() {
    let mut pins = ColdPins::default();
    pins.pin(PENDING_BASE, keys(&["a"]));
    pins.rename(PENDING_BASE, "snap-9");
    assert!(pins.is_pinned("a"));
    pins.unpin(PENDING_BASE);
    assert!(pins.is_pinned("a"));
    pins.unpin("snap-9");
    assert!(!pins.is_pinned("a"));
}

#[test]
fn a_rebuild_keeps_the_pins_of_a_base_in_progress() {
    let mut pins = ColdPins::default();
    let pending = pending_pin_name();
    assert_ne!(pending, pending_pin_name());
    pins.pin(&pending, keys(&["new"]));
    pins.pin("snap-1", keys(&["old"]));
    let kept = keys(&["kept"]);
    pins.rebuild([("snap-2", kept.as_slice())], true);
    assert!(pins.is_pinned("new"));
    assert!(pins.is_pinned("kept"));
    assert!(!pins.is_pinned("old"));
    pins.unpin(&pending);
    assert!(!pins.is_pinned("new"));
}

#[test]
fn incomplete_pins_pin_every_key() {
    let pins = ColdPins::from_bases([], false);
    assert!(pins.is_pinned("anything"));
}
