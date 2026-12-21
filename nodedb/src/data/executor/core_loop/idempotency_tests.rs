use super::*;

#[test]
fn a_full_cache_drops_its_oldest_key() {
    let mut cache = IdempotencyCache::default();
    for key in 0..CAPACITY as u64 {
        cache.record(key, true);
    }
    cache.record(u64::MAX, false);
    assert_eq!(cache.outcome(0), None);
    assert_eq!(cache.outcome(1), Some(true));
    assert_eq!(cache.outcome(u64::MAX), Some(false));
}
