use super::*;

#[test]
fn a_forgotten_key_is_not_carried() {
    let mut keys = CommittedKeys::new(Duration::from_secs(30));
    let start = Instant::now();
    keys.note(1, 4, 0xa, start);
    keys.note(1, 5, 0xb, start);
    keys.forget(1, 4);
    keys.forget(2, 4);
    keys.forget(1, 9);
    assert_eq!(keys.through(1, 9, start).keys, vec![(5, 0xb)]);
}

#[test]
fn keys_at_or_below_the_index_within_the_window_are_returned() {
    let window = Duration::from_secs(30);
    let mut keys = CommittedKeys::new(window);
    let start = Instant::now();
    keys.note(1, 4, 0xa, start);
    keys.note(1, 5, 0, start);
    keys.note(1, 6, 0xb, start);
    keys.note(2, 3, 0xc, start);
    keys.note(1, 9, 0xd, start);

    assert_eq!(keys.through(1, 6, start).keys, vec![(4, 0xa), (6, 0xb)]);
    assert_eq!(keys.through(2, 6, start).keys, vec![(3, 0xc)]);
    assert!(keys.through(1, 6, start + window * 2).keys.is_empty());
}

/// Keys from a group's first index are complete. A process that first saw
/// the group at a later index, or a count bound that dropped keys, leaves
/// the keys complete only above the gap.
#[test]
fn complete_from_names_the_gap() {
    let window = Duration::from_secs(30);
    let start = Instant::now();

    let mut keys = CommittedKeys::new(window);
    keys.note(1, 1, 0xa, start);
    assert_eq!(keys.through(1, 1, start).complete_from, 0);

    keys.note(2, 40, 0xb, start);
    assert_eq!(keys.through(2, 50, start).complete_from, 40);

    assert_eq!(keys.through(3, 50, start).complete_from, 51);

    let mut capped = CommittedKeys::new(window);
    let last = PROPOSAL_LEDGER_CAPACITY as u64 + 3;
    for index in 1..=last {
        capped.note(1, index, index, start);
    }
    assert_eq!(capped.through(1, last, start).complete_from, 4);
}

#[test]
fn keys_past_the_window_are_evicted_on_the_next_note() {
    let window = Duration::from_secs(30);
    let mut keys = CommittedKeys::new(window);
    let start = Instant::now();
    keys.note(1, 1, 0xa, start);
    keys.note(1, 2, 0xb, start + window * 2);
    assert_eq!(keys.groups.get(&1).map(|group| group.keys.len()), Some(1));
}

/// A group idle past the window reports the gap before its next note evicts
/// the keys.
#[test]
fn an_expired_key_is_a_gap_before_its_eviction() {
    let window = Duration::from_secs(30);
    let start = Instant::now();
    let mut keys = CommittedKeys::new(window);
    keys.note(1, 1, 0xa, start);
    keys.note(1, 2, 0xb, start);
    assert_eq!(keys.through(1, 2, start).complete_from, 0);
    assert_eq!(keys.through(1, 2, start + window * 2).complete_from, 3);
}
