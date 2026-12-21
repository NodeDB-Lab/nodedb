use super::*;

#[test]
fn insert_and_tick_expires_key() {
    let mut w = ExpiryWheel::new(1000, 1024);
    w.insert(b"k1".to_vec(), 2000);
    assert_eq!(w.len(), 1);

    // Tick at t=1000: key not yet expired.
    let batch = w.tick(1000);
    assert!(batch.expired.is_empty());

    // Tick at t=2000: key should expire.
    let batch = w.tick(2000);
    assert_eq!(batch.expired.len(), 1);
    assert_eq!(batch.expired[0].0, b"k1");
    assert_eq!(w.len(), 0);
}

#[test]
fn purge_prefix_drops_scoped_entries_across_slots() {
    let mut w = ExpiryWheel::new(1000, 1024);
    let prefix = b"1:users\0";
    // Mix near, far and very far deadlines with a sibling
    // collection/tenant that must NOT be dropped.
    w.insert([prefix, b"a".as_slice()].concat(), 2_000);
    w.insert([prefix, b"b".as_slice()].concat(), 300_000);
    w.insert([prefix, b"c".as_slice()].concat(), 10_000_000);
    w.insert(b"1:orders\0x".to_vec(), 2_000); // different collection
    w.insert(b"2:users\0y".to_vec(), 2_000); // different tenant
    assert_eq!(w.len(), 5);

    let removed = w.purge_prefix(prefix);
    assert_eq!(removed, 3);
    assert_eq!(w.len(), 2);

    // Sibling entries still fire.
    let batch = w.tick(2_000);
    let remaining_keys: Vec<_> = batch.expired.iter().map(|(k, _)| k.clone()).collect();
    assert!(remaining_keys.iter().any(|k| k.starts_with(b"1:orders\0")));
    assert!(remaining_keys.iter().any(|k| k.starts_with(b"2:users\0")));
}

#[test]
fn purge_prefix_empty_prefix_is_noop() {
    let mut w = ExpiryWheel::new(1000, 1024);
    w.insert(b"1:x\0k".to_vec(), 2_000);
    assert_eq!(w.purge_prefix(&[]), 0);
    assert_eq!(w.len(), 1);
}

#[test]
fn cancel_removes_entry() {
    let mut w = ExpiryWheel::new(1000, 1024);
    w.insert(b"k1".to_vec(), 5000);
    assert_eq!(w.len(), 1);

    assert!(w.cancel(b"k1", 5000));
    assert_eq!(w.len(), 0);

    // Tick past expiry — nothing should come out.
    let batch = w.tick(6000);
    assert!(batch.expired.is_empty());
}

#[test]
fn cancel_wrong_expire_fails() {
    let mut w = ExpiryWheel::new(1000, 1024);
    w.insert(b"k1".to_vec(), 5000);

    assert!(!w.cancel(b"k1", 9999)); // Wrong expire_at_ms.
    assert_eq!(w.len(), 1);
}

#[test]
fn reap_budget_limits_per_tick() {
    let mut w = ExpiryWheel::new(1000, 3); // Budget = 3 per tick.

    // Insert 10 keys all expiring at t=1000.
    for i in 0..10u32 {
        w.insert(i.to_be_bytes().to_vec(), 1000);
    }
    assert_eq!(w.len(), 10);

    // First tick: only 3 should be reaped.
    let batch = w.tick(1000);
    assert_eq!(batch.expired.len(), 3);
    assert!(batch.remaining > 0);

    // Second tick: 3 more.
    let batch = w.tick(1000);
    assert_eq!(batch.expired.len(), 3);

    // Third tick: 3 more.
    let batch = w.tick(1000);
    assert_eq!(batch.expired.len(), 3);

    // Fourth tick: last 1.
    let batch = w.tick(1000);
    assert_eq!(batch.expired.len(), 1);
    assert_eq!(batch.remaining, 0);
    assert_eq!(w.len(), 0);
}

#[test]
fn multiple_keys_same_slot() {
    let mut w = ExpiryWheel::new(1000, 1024);
    w.insert(b"a".to_vec(), 3000);
    w.insert(b"b".to_vec(), 3000);
    w.insert(b"c".to_vec(), 3000);
    assert_eq!(w.len(), 3);

    let batch = w.tick(3000);
    assert_eq!(batch.expired.len(), 3);
    assert_eq!(w.len(), 0);
}

#[test]
fn coarse_slot_cascade() {
    let mut w = ExpiryWheel::new(1000, 1024);
    // Key expiring at 300 seconds — past one turn of the wheel.
    w.insert(b"far".to_vec(), 300_000);
    assert_eq!(w.len(), 1);

    // Advance time to just before expiry.
    let batch = w.tick(299_000);
    assert!(batch.expired.is_empty());

    // Advance past expiry.
    let batch = w.tick(300_000);
    assert_eq!(batch.expired.len(), 1);
    assert_eq!(batch.expired[0].0, b"far");
}

#[test]
fn spillover_for_very_far_future() {
    let mut w = ExpiryWheel::new(1000, 1024);
    // Key expiring at 100,000 seconds — many turns of the wheel away.
    w.insert(b"distant".to_vec(), 100_000_000);
    assert_eq!(w.len(), 1);

    // Tick close but not at expiry — should not expire.
    let batch = w.tick(99_999_000);
    assert!(batch.expired.is_empty());

    // Tick past expiry.
    let batch = w.tick(100_000_000);
    assert_eq!(batch.expired.len(), 1);
}

#[test]
fn backlog_gauge_tracks_deferred() {
    let mut w = ExpiryWheel::new(1000, 2);
    for i in 0..5u32 {
        w.insert(i.to_be_bytes().to_vec(), 1000);
    }

    let batch = w.tick(1000);
    assert_eq!(batch.expired.len(), 2);
    assert!(w.backlog() > 0);

    // Drain backlog.
    let batch = w.tick(1000);
    assert_eq!(batch.expired.len(), 2);
    let batch = w.tick(1000);
    assert_eq!(batch.expired.len(), 1);
    assert_eq!(w.backlog(), 0);
}

#[test]
fn cancel_finds_an_entry_after_the_wheel_advanced() {
    let mut wheel = ExpiryWheel::new(1000, 16);
    let deadlines = [1_500, 90_000, 1_000_000, 100_000_000];
    for (i, at) in deadlines.iter().enumerate() {
        wheel.insert(vec![i as u8], *at);
    }
    assert!(wheel.tick(1_200).expired.is_empty());
    for (i, at) in deadlines.iter().enumerate() {
        assert!(wheel.cancel(&[i as u8], *at), "deadline {at}");
    }
    assert!(wheel.is_empty());
}
