use super::*;

#[test]
fn cache_hit() {
    let cache = ProcedureBlockCache::new(100);
    let body = "BEGIN RETURN 42; END";
    let b1 = cache.get_or_parse(body).unwrap();
    let b2 = cache.get_or_parse(body).unwrap();
    assert!(Arc::ptr_eq(&b1, &b2)); // Same Arc = cache hit
    assert_eq!(cache.len(), 1);
}

#[test]
fn cache_miss_different_body() {
    let cache = ProcedureBlockCache::new(100);
    let b1 = cache.get_or_parse("BEGIN RETURN 1; END").unwrap();
    let b2 = cache.get_or_parse("BEGIN RETURN 2; END").unwrap();
    assert!(!Arc::ptr_eq(&b1, &b2));
    assert_eq!(cache.len(), 2);
}

#[test]
fn lru_eviction() {
    let cache = ProcedureBlockCache::new(2);
    cache.get_or_parse("BEGIN RETURN 1; END").unwrap();
    cache.get_or_parse("BEGIN RETURN 2; END").unwrap();
    assert_eq!(cache.len(), 2);

    // Third entry evicts the first.
    cache.get_or_parse("BEGIN RETURN 3; END").unwrap();
    assert_eq!(cache.len(), 2);
}

#[test]
fn parse_error_not_cached() {
    let cache = ProcedureBlockCache::new(100);
    assert!(cache.get_or_parse("not valid sql").is_err());
    assert_eq!(cache.len(), 0);
}

#[test]
fn clear_cache() {
    let cache = ProcedureBlockCache::new(100);
    cache.get_or_parse("BEGIN RETURN 1; END").unwrap();
    cache.get_or_parse("BEGIN RETURN 2; END").unwrap();
    cache.clear();
    assert!(cache.is_empty());
}
