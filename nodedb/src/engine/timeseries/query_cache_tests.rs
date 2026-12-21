use super::*;

const T1: u64 = 1;
const T2: u64 = 2;

#[test]
fn basic_cache_roundtrip() {
    let mut cache = QueryCache::new(1024 * 1024);
    let data = vec![1u8, 2, 3, 4];
    cache.insert(T1, 100, 42, data.clone());
    assert_eq!(cache.get(T1, 100, 42), Some(data.as_slice()));
    assert_eq!(cache.len(), 1);
}

#[test]
fn cache_miss() {
    let cache = QueryCache::new(1024);
    assert!(cache.get(T1, 100, 42).is_none());
}

#[test]
fn tenant_isolation() {
    let mut cache = QueryCache::new(1024 * 1024);
    let data_t1 = vec![1u8, 2, 3];
    let data_t2 = vec![4u8, 5, 6];

    // Same partition_id and query_hash, different tenants.
    cache.insert(T1, 100, 42, data_t1.clone());
    cache.insert(T2, 100, 42, data_t2.clone());

    assert_eq!(cache.get(T1, 100, 42), Some(data_t1.as_slice()));
    assert_eq!(cache.get(T2, 100, 42), Some(data_t2.as_slice()));
    // Cross-tenant lookup must miss.
    assert!(cache.get(T2, 100, 99).is_none());
    assert_eq!(cache.len(), 2);
}

#[test]
fn lru_eviction() {
    let mut cache = QueryCache::new(100);
    cache.insert(T1, 1, 0, vec![0u8; 40]);
    cache.insert(T1, 2, 0, vec![0u8; 40]);
    assert_eq!(cache.len(), 2);

    // This should evict partition 1's entry.
    cache.insert(T1, 3, 0, vec![0u8; 40]);
    assert_eq!(cache.len(), 2);
    assert!(cache.get(T1, 1, 0).is_none()); // Evicted.
    assert!(cache.get(T1, 3, 0).is_some());
}

#[test]
fn invalidate_partition() {
    let mut cache = QueryCache::new(1024);
    cache.insert(T1, 100, 1, vec![1]);
    cache.insert(T1, 100, 2, vec![2]);
    cache.insert(T1, 200, 1, vec![3]);
    // Different tenant, same partition_id — must NOT be invalidated.
    cache.insert(T2, 100, 1, vec![4]);
    assert_eq!(cache.len(), 4);

    cache.invalidate_partition(T1, 100);
    assert_eq!(cache.len(), 2);
    assert!(cache.get(T1, 200, 1).is_some());
    assert!(cache.get(T2, 100, 1).is_some()); // Other tenant unaffected.
}

#[test]
fn evict_tenant() {
    let mut cache = QueryCache::new(1024);
    cache.insert(T1, 100, 1, vec![1]);
    cache.insert(T1, 200, 2, vec![2]);
    cache.insert(T2, 100, 1, vec![3]);
    assert_eq!(cache.len(), 3);

    cache.evict_tenant(T1);
    assert_eq!(cache.len(), 1);
    assert!(cache.get(T1, 100, 1).is_none());
    assert!(cache.get(T2, 100, 1).is_some());
}

#[test]
fn query_hash_deterministic() {
    let h1 = query_hash("cpu", 1000, 2000, 60000);
    let h2 = query_hash("cpu", 1000, 2000, 60000);
    assert_eq!(h1, h2);

    let h3 = query_hash("mem", 1000, 2000, 60000);
    assert_ne!(h1, h3);
}
