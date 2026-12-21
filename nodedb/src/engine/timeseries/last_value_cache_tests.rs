use super::*;

fn sid(id: u64) -> SeriesId {
    id
}

#[test]
fn insert_and_get() {
    let mut cache = LastValueCache::new();
    let sid = sid(42);

    assert!(cache.update(sid, 1000, 87.3, 1));
    let entry = cache.get(sid).unwrap();
    assert_eq!(entry.ts, 1000);
    assert_eq!(entry.ordinal, 1);
    assert!((entry.value - 87.3).abs() < 1e-12);
}

#[test]
fn newer_timestamp_updates() {
    let mut cache = LastValueCache::new();
    let sid = sid(1);

    cache.update(sid, 1000, 10.0, 1);
    assert!(cache.update(sid, 2000, 20.0, 2));

    let entry = cache.get(sid).unwrap();
    assert_eq!(entry.ts, 2000);
    assert!((entry.value - 20.0).abs() < 1e-12);
}

#[test]
fn older_timestamp_skipped() {
    let mut cache = LastValueCache::new();
    let sid = sid(1);

    cache.update(sid, 2000, 20.0, 1);
    assert!(!cache.update(sid, 1000, 10.0, 2)); // Older, should skip.

    let entry = cache.get(sid).unwrap();
    assert_eq!(entry.ts, 2000);
}

#[test]
fn same_timestamp_updates() {
    let mut cache = LastValueCache::new();
    let sid = sid(1);

    cache.update(sid, 1000, 10.0, 1);
    assert!(cache.update(sid, 1000, 99.0, 2)); // Same ts, should update (last-write-wins).

    assert!((cache.get(sid).unwrap().value - 99.0).abs() < 1e-12);
}

#[test]
fn multiple_series() {
    let mut cache = LastValueCache::new();
    cache.update(sid(1), 100, 1.0, 1);
    cache.update(sid(2), 200, 2.0, 1);
    cache.update(sid(3), 300, 3.0, 1);

    assert_eq!(cache.len(), 3);
    assert!((cache.get(sid(2)).unwrap().value - 2.0).abs() < 1e-12);
}

#[test]
fn all_returns_all_entries() {
    let mut cache = LastValueCache::new();
    cache.update(sid(1), 100, 1.0, 1);
    cache.update(sid(2), 200, 2.0, 1);

    let all: Vec<_> = cache.all().collect();
    assert_eq!(all.len(), 2);
}

#[test]
fn remove_series() {
    let mut cache = LastValueCache::new();
    let sid = sid(1);
    cache.update(sid, 100, 10.0, 1);
    assert!(cache.remove(sid));
    assert!(cache.get(sid).is_none());
    assert!(!cache.remove(sid)); // Already removed.
}

#[test]
fn clear_cache() {
    let mut cache = LastValueCache::new();
    cache.update(sid(1), 100, 1.0, 1);
    cache.update(sid(2), 200, 2.0, 1);
    cache.clear();
    assert!(cache.is_empty());
}

#[test]
fn nonexistent_series() {
    let cache = LastValueCache::new();
    assert!(cache.get(sid(999)).is_none());
}

/// A read at ordinal `S` sees the value current at `S`: neither a
/// value written after `S` nor a series first written after it.
#[test]
fn a_read_at_an_ordinal_sees_the_value_current_then() {
    let mut cache = LastValueCache::new();
    cache.update(sid(1), 100, 1.0, 10);
    cache.update(sid(1), 200, 2.0, 20);
    cache.update(sid(1), 300, 3.0, 30);
    cache.update(sid(2), 50, 5.0, 25);

    let value_at = |at: i64| {
        cache
            .get_at(sid(1), at)
            .expect("reachable")
            .map(|entry| entry.value)
    };
    assert_eq!(value_at(9), None);
    assert_eq!(value_at(10), Some(1.0));
    assert_eq!(value_at(29), Some(2.0));
    assert_eq!(value_at(30), Some(3.0));
    let mut at_22: Vec<SeriesId> = cache
        .all_at(22)
        .expect("reachable")
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    at_22.sort_unstable();
    assert_eq!(at_22, vec![sid(1)], "series 2 starts after 22");
}

/// Versions no read reaches leave once the horizon passes their
/// successor, and a read below the horizon is refused.
#[test]
fn the_horizon_drops_unreachable_versions() {
    let mut cache = LastValueCache::new();
    cache.update(sid(1), 100, 1.0, 10);
    cache.update(sid(1), 200, 2.0, 20);
    cache.set_horizon(25);
    cache.update(sid(1), 300, 3.0, 30);
    assert_eq!(
        cache
            .get_at(sid(1), 25)
            .expect("reachable")
            .map(|e| e.value),
        Some(2.0)
    );
    assert_eq!(
        cache.get_at(sid(1), 15).err(),
        Some(LastValueGap::Pruned { below: 25 })
    );
}

/// A read below an eviction is refused: the evicted series were
/// visible to it.
#[test]
fn a_read_below_an_eviction_is_refused() {
    let mut cache = LastValueCache::new();
    cache.update(sid(1), 100, 1.0, 10);
    cache.update(sid(2), 900, 9.0, 11);
    assert_eq!(cache.evict_older_than(500, 40), vec![sid(1)]);
    assert_eq!(
        cache.all_at(39).err(),
        Some(LastValueGap::Evicted { at: 40 })
    );
    assert_eq!(cache.all_at(40).expect("reachable").len(), 1);
}
