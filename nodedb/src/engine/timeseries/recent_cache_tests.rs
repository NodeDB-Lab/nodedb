use super::*;

const T1: u64 = 1;
const T2: u64 = 2;

fn make_partition(min_ts: i64, max_ts: i64, rows: usize) -> CachedPartition {
    CachedPartition {
        min_ts,
        max_ts,
        timestamps: vec![min_ts; rows],
        values: vec![0.0; rows],
        memory_bytes: rows * 16,
    }
}

#[test]
fn basic_insert_and_get() {
    let mut cache = RecentWindowCache::new(1_000_000, 3_600_000);
    cache.insert(T1, "metrics", make_partition(1000, 2000, 100));
    assert!(cache.get(T1, "metrics", 1000).is_some());
    assert_eq!(cache.len(), 1);
}

#[test]
fn tenant_isolation() {
    let mut cache = RecentWindowCache::new(1_000_000, 3_600_000);
    cache.insert(T1, "metrics", make_partition(1000, 2000, 10));
    cache.insert(T2, "metrics", make_partition(1000, 2000, 10));

    // Same collection + min_ts, different tenants — both exist.
    assert!(cache.get(T1, "metrics", 1000).is_some());
    assert!(cache.get(T2, "metrics", 1000).is_some());
    // Cross-tenant lookup must miss.
    assert!(cache.get(T1, "metrics", 9999).is_none());
    assert_eq!(cache.len(), 2);
}

#[test]
fn hot_window_check() {
    let cache = RecentWindowCache::new(1_000_000, 3_600_000);
    let now = 10_000_000;
    assert!(cache.is_in_hot_window(now - 1_000_000, now));
    assert!(!cache.is_in_hot_window(now - 5_000_000, now));
}

#[test]
fn evict_cold() {
    let mut cache = RecentWindowCache::new(1_000_000, 3_600_000);
    // Old partition: max_ts=2000, will be cold at now=10_000_000.
    cache.insert(T1, "m", make_partition(1000, 2000, 10));
    // Recent partition: max_ts=9_000_000, within hot window at now=10_000_000.
    cache.insert(T1, "m", make_partition(8_000_000, 9_000_000, 10));
    assert_eq!(cache.len(), 2);

    cache.evict_cold(10_000_000);
    assert_eq!(cache.len(), 1);
    assert!(cache.get(T1, "m", 1000).is_none()); // Evicted (cold).
    assert!(cache.get(T1, "m", 8_000_000).is_some()); // Kept (hot).
}

#[test]
fn evict_tenant() {
    let mut cache = RecentWindowCache::new(1_000_000, 3_600_000);
    cache.insert(T1, "m", make_partition(1000, 2000, 10));
    cache.insert(T1, "m", make_partition(3000, 4000, 10));
    cache.insert(T2, "m", make_partition(1000, 2000, 10));
    assert_eq!(cache.len(), 3);

    cache.evict_tenant(T1);
    assert_eq!(cache.len(), 1);
    assert!(cache.get(T1, "m", 1000).is_none());
    assert!(cache.get(T2, "m", 1000).is_some());
}

#[test]
fn lru_eviction() {
    let mut cache = RecentWindowCache::new(500, 3_600_000);
    cache.insert(T1, "m", make_partition(1000, 2000, 20)); // 320 bytes
    cache.insert(T1, "m", make_partition(3000, 4000, 20)); // 320 bytes → evicts first
    assert_eq!(cache.len(), 1);
    assert!(cache.get(T1, "m", 1000).is_none());
    assert!(cache.get(T1, "m", 3000).is_some());
}
