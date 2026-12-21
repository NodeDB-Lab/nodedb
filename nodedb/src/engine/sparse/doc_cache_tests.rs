use nodedb_types::Surrogate;

use super::*;

fn key(surrogate: u32) -> StorageKey {
    StorageKey::for_surrogate(Surrogate::new(surrogate))
}

// ── Basic API ─────────────────────────────────────────────────────────────

#[test]
fn basic_put_get() {
    let mut cache = DocCache::new(16);
    cache.put(0, 1, "users", &key(1), 1, b"alice");
    assert_eq!(cache.get(0, 1, "users", &key(1)), Some(b"alice".as_slice()));
    assert_eq!(cache.get(0, 1, "users", &key(2)), None);
}

#[test]
fn a_cut_below_the_cached_version_misses() {
    let mut cache = DocCache::new(16);
    cache.put(0, 1, "users", &key(1), 200, b"alice");
    assert_eq!(cache.get_at(0, 1, "users", &key(1), Some(150)), None);
    assert_eq!(
        cache.get_at(0, 1, "users", &key(1), Some(200)),
        Some(b"alice".as_slice())
    );
    assert_eq!(
        cache.get_at(0, 1, "users", &key(1), None),
        Some(b"alice".as_slice())
    );
}

#[test]
fn overwrite_updates_value() {
    let mut cache = DocCache::new(16);
    cache.put(0, 1, "users", &key(1), 1, b"alice");
    cache.put(0, 1, "users", &key(1), 1, b"ALICE");
    assert_eq!(cache.get(0, 1, "users", &key(1)), Some(b"ALICE".as_slice()));
}

#[test]
fn invalidate_removes_entry() {
    let mut cache = DocCache::new(16);
    cache.put(0, 1, "users", &key(1), 1, b"alice");
    cache.invalidate(0, 1, "users", &key(1));
    assert_eq!(cache.get(0, 1, "users", &key(1)), None);
}

#[test]
fn tenant_isolation() {
    let mut cache = DocCache::new(16);
    cache.put(0, 1, "users", &key(1), 1, b"tenant1");
    cache.put(0, 2, "users", &key(1), 1, b"tenant2");
    assert_eq!(
        cache.get(0, 1, "users", &key(1)),
        Some(b"tenant1".as_slice())
    );
    assert_eq!(
        cache.get(0, 2, "users", &key(1)),
        Some(b"tenant2".as_slice())
    );
}

#[test]
fn hit_rate_tracking() {
    let mut cache = DocCache::new(16);
    cache.put(0, 1, "c", &key(1), 1, b"1");
    cache.get(0, 1, "c", &key(1)); // hit
    cache.get(0, 1, "c", &key(1)); // hit
    cache.get(0, 1, "c", &key(2)); // miss
    assert!((cache.hit_rate() - 0.6667).abs() < 0.01);
    assert_eq!(cache.total_lookups(), 3);
}

// ── Per-database isolation ─────────────────────────────────────────────

#[test]
fn cache_key_uniqueness_across_databases() {
    let mut cache = DocCache::new(16);
    cache.put(1, 5, "col", &key(1), 1, b"db1");
    cache.put(2, 5, "col", &key(1), 1, b"db2");
    assert_eq!(cache.get(1, 5, "col", &key(1)), Some(b"db1".as_slice()));
    assert_eq!(cache.get(2, 5, "col", &key(1)), Some(b"db2".as_slice()));
}

// ── Weighted eviction ─────────────────────────────────────────────────

#[test]
fn hot_db_does_not_evict_cold_db_below_proportional_share() {
    // total capacity = 8; DB1 weight=1, DB2 weight=1 → fair share = 4 each.
    // Fill DB1 with 4, DB2 with 4 → exactly at capacity.
    // Then push 4 more into DB1 → DB1 should be evicted from, not DB2.
    let mut cache = DocCache::new(8);
    cache.set_database_weight(1, 1);
    cache.set_database_weight(2, 1);

    for i in 0..4u32 {
        cache.put(1, 1, "c", &key(i), 1, b"v");
    }
    for i in 0..4u32 {
        cache.put(2, 1, "c", &key(1000 + i), 1, b"v");
    }
    assert_eq!(cache.len(), 8);

    // Push 4 more into DB1 — DB1 is 4/1=4.0 overshooting, DB2 is 4/1=4.0 equal.
    // Since DB1 gets more new inserts, DB1's overshoot grows first and it
    // gets evicted. DB2 should retain all 4 entries.
    for i in 4..8u32 {
        cache.put(1, 1, "c", &key(i), 1, b"v");
    }

    let db2_resident: usize = (0..4u32)
        .filter(|i| cache.get(2, 1, "c", &key(1000 + i)).is_some())
        .count();
    assert_eq!(
        db2_resident, 4,
        "DB2 should retain all 4 entries; resident={db2_resident}"
    );
}

#[test]
fn weight_ratio_affects_resident_sets() {
    // DB1 weight=1, DB2 weight=4 → under pressure DB2 keeps 4x more entries.
    let capacity = 10;
    let mut cache = DocCache::new(capacity);
    cache.set_database_weight(1, 1);
    cache.set_database_weight(2, 4);

    // Fill with 5 DB1 and 5 DB2 entries.
    for i in 0..5u32 {
        cache.put(1, 1, "c", &key(i), 1, b"v");
        cache.put(2, 1, "c", &key(1000 + i), 1, b"v");
    }
    assert_eq!(cache.len(), capacity);

    // Add 5 more DB1 entries to trigger eviction. DB2 (weight=4) should
    // retain more entries than DB1 (weight=1).
    for i in 5..10u32 {
        cache.put(1, 1, "c", &key(i), 1, b"v");
    }

    let db1_count = (0..10u32)
        .filter(|i| cache.get(1, 1, "c", &key(*i)).is_some())
        .count();
    let db2_count = (0..5u32)
        .filter(|i| cache.get(2, 1, "c", &key(1000 + i)).is_some())
        .count();
    assert!(
        db2_count > db1_count,
        "DB2 (weight=4) should have more resident entries than DB1 (weight=1); db2={db2_count} db1={db1_count}"
    );
}

#[test]
fn evict_collection_removes_correct_entries() {
    let mut cache = DocCache::new(16);
    cache.put(1, 1, "col_a", &key(1), 1, b"1");
    cache.put(1, 1, "col_b", &key(1), 1, b"2");
    cache.put(2, 1, "col_a", &key(1), 1, b"3");

    cache.evict_collection(1, 1, "col_a");
    assert_eq!(cache.get(1, 1, "col_a", &key(1)), None);
    assert_eq!(cache.get(1, 1, "col_b", &key(1)), Some(b"2".as_slice()));
    assert_eq!(cache.get(2, 1, "col_a", &key(1)), Some(b"3".as_slice()));
}

#[test]
fn evict_tenant_removes_correct_entries() {
    let mut cache = DocCache::new(16);
    cache.put(1, 1, "col", &key(1), 1, b"t1");
    cache.put(1, 2, "col", &key(1), 1, b"t2");
    cache.put(2, 1, "col", &key(1), 1, b"db2");

    cache.evict_tenant(1, 1);
    assert_eq!(cache.get(1, 1, "col", &key(1)), None);
    assert_eq!(cache.get(1, 2, "col", &key(1)), Some(b"t2".as_slice()));
    assert_eq!(cache.get(2, 1, "col", &key(1)), Some(b"db2".as_slice()));
}

#[test]
fn zero_capacity_caches_nothing() {
    let mut cache = DocCache::new(0);
    cache.put(1, 1, "col", &key(1), 1, b"v1");
    assert!(cache.is_empty());
    assert_eq!(cache.len(), 0);
    assert_eq!(cache.get(1, 1, "col", &key(1)), None);
}

#[test]
fn invalidate_then_reinsert_preserves_fifo_order() {
    let mut cache = DocCache::new(2);
    cache.put(1, 1, "col", &key(1), 1, b"a1");
    cache.invalidate(1, 1, "col", &key(1));
    cache.put(1, 1, "col", &key(2), 2, b"b");
    cache.put(1, 1, "col", &key(1), 3, b"a2");
    cache.put(1, 1, "col", &key(3), 4, b"c");
    assert_eq!(cache.get(1, 1, "col", &key(2)), None);
    assert_eq!(cache.get(1, 1, "col", &key(1)), Some(b"a2".as_slice()));
    assert_eq!(cache.get(1, 1, "col", &key(3)), Some(b"c".as_slice()));
}
