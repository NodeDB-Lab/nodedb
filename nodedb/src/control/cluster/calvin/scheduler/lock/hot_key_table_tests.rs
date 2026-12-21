use super::*;
use std::sync::Arc;

fn key() -> LockKey {
    LockKey::Surrogate {
        collection: Arc::from("docs"),
        surrogate: 42,
    }
}

#[test]
fn below_threshold_is_not_hot() {
    let mut table = HotKeyTable::new();
    let now = Instant::now();
    let k = key();
    table.record_abort(&k, now);
    table.record_abort(&k, now + Duration::from_secs(1));
    assert!(!table.is_hot(&k, now + Duration::from_secs(1)));
}

#[test]
fn at_threshold_is_hot() {
    let mut table = HotKeyTable::new();
    let now = Instant::now();
    let k = key();
    table.record_abort(&k, now);
    table.record_abort(&k, now + Duration::from_secs(1));
    table.record_abort(&k, now + Duration::from_secs(2));
    assert!(table.is_hot(&k, now + Duration::from_secs(2)));
}

#[test]
fn window_expiry_resets_to_not_hot() {
    let mut table = HotKeyTable::new();
    let now = Instant::now();
    let k = key();
    table.record_abort(&k, now);
    table.record_abort(&k, now + Duration::from_secs(1));
    table.record_abort(&k, now + Duration::from_secs(2));
    assert!(table.is_hot(&k, now + Duration::from_secs(2)));

    // Past the window: the next abort resets the counter to 1.
    let later = now + HOT_KEY_WINDOW + Duration::from_secs(1);
    table.record_abort(&k, later);
    assert!(!table.is_hot(&k, later));
}

#[test]
fn fresh_key_is_not_hot() {
    let table = HotKeyTable::new();
    let now = Instant::now();
    assert!(!table.is_hot(&key(), now));
}

#[test]
fn cap_evicts_expired_windows_before_dropping_new_keys() {
    let mut table = HotKeyTable::new();
    let now = Instant::now();
    let collection: Arc<str> = Arc::from("docs");
    for surrogate in 0..65_536u32 {
        let k = LockKey::Surrogate {
            collection: Arc::clone(&collection),
            surrogate,
        };
        table.record_abort(&k, now);
    }
    assert_eq!(table.counts.len(), 65_536);

    let extra = LockKey::Surrogate {
        collection: Arc::clone(&collection),
        surrogate: 65_536,
    };
    // Within the active window, new keys are shed once at capacity.
    for _ in 0..HOT_KEY_ABORT_THRESHOLD {
        table.record_abort(&extra, now);
    }
    assert_eq!(table.counts.len(), 65_536);
    assert!(!table.is_hot(&extra, now));

    // After the window expires, stale entries are evicted so new keys work.
    let later = now + HOT_KEY_WINDOW + Duration::from_secs(1);
    for _ in 0..HOT_KEY_ABORT_THRESHOLD {
        table.record_abort(&extra, later);
    }
    assert_eq!(table.counts.len(), 1);
    assert!(table.is_hot(&extra, later));
}
