// SPDX-License-Identifier: BUSL-1.1

//! Unit tests of `api.rs`.

use nodedb_types::Surrogate;

use super::super::super::entry::NO_EXPIRY;
use super::super::types::KvHashTable;

fn make_table() -> KvHashTable {
    KvHashTable::new(16, 0.75, 4, 64)
}

#[test]
fn basic_put_get_delete() {
    let mut t = make_table();
    assert!(t.is_empty());

    t.put(b"key1", b"value1", NO_EXPIRY, Surrogate::new(1), 1);
    assert_eq!(t.len(), 1);
    assert_eq!(t.get(b"key1", 0), Some(b"value1".as_slice()));

    t.put(b"key2", b"value2", NO_EXPIRY, Surrogate::new(2), 1);
    assert_eq!(t.len(), 2);

    assert!(t.delete(b"key1", 0));
    assert_eq!(t.len(), 1);
    assert!(t.get(b"key1", 0).is_none());
    assert_eq!(t.get(b"key2", 0), Some(b"value2".as_slice()));
}

#[test]
fn overwrite_returns_old_value() {
    let mut t = make_table();
    assert!(
        t.put(b"k", b"v1", NO_EXPIRY, Surrogate::new(1), 1)
            .is_none()
    );
    let old = t.put(b"k", b"v2", NO_EXPIRY, Surrogate::new(1), 1);
    assert_eq!(old, Some(b"v1".to_vec()));
    assert_eq!(t.get(b"k", 0), Some(b"v2".as_slice()));
    assert_eq!(t.len(), 1);
}

#[test]
fn delete_nonexistent_returns_false() {
    let mut t = make_table();
    assert!(!t.delete(b"nope", 0));
}

#[test]
fn lazy_expiry_on_get() {
    let mut t = make_table();
    t.put(b"k", b"v", 1000, Surrogate::new(1), 1);

    assert_eq!(t.get(b"k", 999), Some(b"v".as_slice()));
    assert!(t.get(b"k", 1000).is_none()); // Expired.
    assert!(t.get(b"k", 2000).is_none());
}

#[test]
fn set_expire_and_persist() {
    let mut t = make_table();
    t.put(b"k", b"v", NO_EXPIRY, Surrogate::new(1), 1);

    assert!(t.set_expire(b"k", 5000, 1));
    assert!(t.get(b"k", 4999).is_some());
    assert!(t.get(b"k", 5000).is_none());

    // Reset expiry to force it to be visible again — need to re-put.
    t.put(b"k", b"v", 10000, Surrogate::new(1), 1);
    assert!(t.persist(b"k", 1));
    assert!(t.get(b"k", u64::MAX).is_some()); // Never expires.
}

#[test]
fn reap_expired_removes_matching() {
    let mut t = make_table();
    t.put(b"k", b"v", 5000, Surrogate::new(1), 1);

    // Wrong expire_at_ms — should not reap.
    assert!(!t.reap_expired(b"k", 9999, 1));
    assert_eq!(t.len(), 1);

    // Correct expire_at_ms — should reap.
    assert!(t.reap_expired(b"k", 5000, 1));
    assert_eq!(t.len(), 0);
}

#[test]
fn incremental_rehash() {
    let mut t = KvHashTable::new(16, 0.5, 2, 64);

    // Fill to trigger rehash (>50% of 16 = >8 entries).
    for i in 0..10u32 {
        let key = format!("key{i:03}");
        let val = format!("val{i:03}");
        t.put(
            key.as_bytes(),
            val.as_bytes(),
            NO_EXPIRY,
            Surrogate::new(i + 1),
            1,
        );
    }

    // Rehash should have been triggered.
    // Continue inserting to drive incremental migration.
    for i in 10..20u32 {
        let key = format!("key{i:03}");
        let val = format!("val{i:03}");
        t.put(
            key.as_bytes(),
            val.as_bytes(),
            NO_EXPIRY,
            Surrogate::new(i + 1),
            1,
        );
    }

    // All entries should be findable.
    for i in 0..20 {
        let key = format!("key{i:03}");
        let val = format!("val{i:03}");
        assert_eq!(
            t.get(key.as_bytes(), 0),
            Some(val.as_bytes()),
            "missing key{i:03}"
        );
    }
    assert_eq!(t.len(), 20);
}

#[test]
fn overflow_values() {
    let mut t = KvHashTable::new(16, 0.75, 4, 8); // 8-byte inline threshold.
    let small = b"tiny".to_vec(); // 4 bytes — inline.
    let large = vec![0xAB; 100]; // 100 bytes — overflow.

    t.put(b"s", &small, NO_EXPIRY, Surrogate::new(1), 1);
    t.put(b"l", &large, NO_EXPIRY, Surrogate::new(2), 1);

    assert_eq!(t.get(b"s", 0), Some(small.as_slice()));
    assert_eq!(t.get(b"l", 0), Some(large.as_slice()));
}

#[test]
fn many_inserts_and_deletes_no_corruption() {
    let mut t = KvHashTable::new(32, 0.75, 8, 64);

    // Insert 500 keys.
    for i in 0u32..500 {
        t.put(
            &i.to_be_bytes(),
            &(i * 7).to_be_bytes(),
            NO_EXPIRY,
            Surrogate::new(i + 1),
            1,
        );
    }
    assert_eq!(t.len(), 500);

    // Delete even keys.
    for i in (0u32..500).step_by(2) {
        let key = i.to_be_bytes().to_vec();
        assert!(t.delete(&key, 0), "failed to delete key {i}");
    }
    assert_eq!(t.len(), 250);

    // Verify odd keys are still present.
    for i in (1u32..500).step_by(2) {
        let key = i.to_be_bytes();
        let expected = (i * 7).to_be_bytes();
        assert_eq!(
            t.get(&key, 0),
            Some(expected.as_slice()),
            "missing odd key {i}"
        );
    }

    // Verify even keys are gone.
    for i in (0u32..500).step_by(2) {
        let key = i.to_be_bytes();
        assert!(t.get(&key, 0).is_none(), "even key {i} should be deleted");
    }
}

#[test]
fn get_entry_meta_returns_ttl_info() {
    let mut t = make_table();
    // Key without TTL.
    t.put(b"persistent", b"v", NO_EXPIRY, Surrogate::new(1), 1);
    let meta = t.get_entry_meta(b"persistent").unwrap();
    assert!(!meta.has_ttl);
    assert_eq!(meta.expire_at_ms, NO_EXPIRY);

    // Key with TTL.
    t.put(b"ephemeral", b"v", 5000, Surrogate::new(2), 1);
    let meta = t.get_entry_meta(b"ephemeral").unwrap();
    assert!(meta.has_ttl);
    assert_eq!(meta.expire_at_ms, 5000);

    // Non-existent key.
    assert!(t.get_entry_meta(b"nope").is_none());
}

#[test]
fn surrogate_round_trip_via_reverse_map() {
    let mut t = make_table();
    let s1 = Surrogate::new(101);
    let s2 = Surrogate::new(202);

    t.put(b"alpha", b"v1", NO_EXPIRY, s1, 1);
    t.put(b"beta", b"v2", NO_EXPIRY, s2, 1);

    assert_eq!(t.surrogate_count(), 2);
    assert_eq!(t.key_for_surrogate(s1), Some(b"alpha".as_slice()));
    assert_eq!(t.key_for_surrogate(s2), Some(b"beta".as_slice()));
    assert!(t.key_for_surrogate(Surrogate::new(999)).is_none());
    assert!(t.key_for_surrogate(Surrogate::ZERO).is_none());

    // Updating an existing key keeps the surrogate it was first bound
    // under (the assigner is idempotent).
    t.put(b"alpha", b"v1b", NO_EXPIRY, Surrogate::new(303), 1);
    assert_eq!(t.key_for_surrogate(s1), Some(b"alpha".as_slice()));
    assert!(t.key_for_surrogate(Surrogate::new(303)).is_none());

    // Delete drops the reverse mapping.
    assert!(t.delete(b"alpha", 0));
    assert!(t.key_for_surrogate(s1).is_none());
    assert_eq!(t.surrogate_count(), 1);
}

/// A rewrite replaces the value and keeps the entry's bound surrogate, and
/// a rewrite of an absent key writes nothing.
#[test]
fn rewrite_keeps_the_bound_surrogate() {
    let mut t = make_table();
    let s = Surrogate::new(7);
    t.put(b"k", b"v", NO_EXPIRY, s, 1);

    assert_eq!(t.rewrite(b"k", b"v2", NO_EXPIRY, 1), Some(b"v".to_vec()));
    assert_eq!(t.get(b"k", 0), Some(b"v2".as_slice()));
    assert_eq!(t.key_for_surrogate(s), Some(b"k".as_slice()));

    assert!(t.rewrite(b"absent", b"v", NO_EXPIRY, 1).is_none());
    assert!(t.get(b"absent", 0).is_none());
    assert_eq!(t.surrogate_count(), 1);
}

#[test]
fn mem_usage_grows_with_entries() {
    let mut t = make_table();
    let base = t.mem_usage();

    for i in 0..100u32 {
        t.put(
            &i.to_be_bytes(),
            &[0u8; 32],
            NO_EXPIRY,
            Surrogate::new(i + 1),
            1,
        );
    }

    assert!(t.mem_usage() > base);
}

/// Find `count` distinct keys whose ideal slot in a `cap`-slot table is `slot`.
fn colliding_keys(cap: usize, slot: usize, count: usize) -> Vec<Vec<u8>> {
    let mut out = Vec::with_capacity(count);
    let mut n = 0u64;
    while out.len() < count {
        let k = n.to_be_bytes().to_vec();
        let idx = (super::hash_key(&k) as usize) & (cap - 1);
        if idx == slot {
            out.push(k);
        }
        n += 1;
    }
    out
}

#[test]
fn rehash_step_keeps_displaced_neighbors_reachable_without_duplicates() {
    // Capacity 8, threshold 0.25 (>2 triggers rehash), batch size 1.
    let mut t = KvHashTable::new(8, 0.25, 1, 64);
    let keys = colliding_keys(8, 2, 4);

    t.put(&keys[0], b"v0", NO_EXPIRY, Surrogate::new(1), 1);
    t.put(&keys[1], b"v1", NO_EXPIRY, Surrogate::new(2), 2);
    // Third colliding key triggers rehash (3/8 = 0.375 > 0.25); inserted in primary.
    t.put(&keys[2], b"v2", NO_EXPIRY, Surrogate::new(3), 3);
    assert!(t.is_rehashing());

    // Batch 1 migrates old[2] (`keys[0]`). Without backward-shift repair on
    // `rehash_source`, `keys[1]` stays stranded at old[3] behind None at old[2].
    t.put(&keys[3], b"v3", NO_EXPIRY, Surrogate::new(4), 4);

    assert_eq!(t.get(&keys[1], 0), Some(b"v1".as_slice()));
    let old = t.put(&keys[1], b"v1_new", NO_EXPIRY, Surrogate::new(99), 5);
    assert_eq!(old, Some(b"v1".to_vec()));
    assert_eq!(t.len(), 4);
    assert!(t.delete(&keys[1], 6));
    assert!(t.get(&keys[1], 0).is_none());
    assert_eq!(t.len(), 3);
}

#[test]
fn put_migrating_from_rehash_source_keeps_displaced_neighbors_reachable() {
    let mut t = KvHashTable::new(8, 0.25, 1, 64);
    let keys = colliding_keys(8, 5, 3);
    let probe_zero = colliding_keys(8, 0, 1);

    // Two colliding keys at ideal slot 5, plus an unrelated key at slot 0 so
    // the next `rehash_step` touches slot 0 and leaves old[5..=6] untouched.
    t.put(&keys[0], b"k0", NO_EXPIRY, Surrogate::new(1), 1);
    t.put(&keys[1], b"k1", NO_EXPIRY, Surrogate::new(2), 2);
    t.put(&probe_zero[0], b"z0", NO_EXPIRY, Surrogate::new(3), 3);
    assert!(t.is_rehashing());

    // Update `keys[0]` while it sits in `old_slots[5]`: removing it must
    // shift `keys[1]` back from `old_slots[6]` to `old_slots[5]`.
    let prev = t.put(&keys[0], b"k0_new", NO_EXPIRY, Surrogate::new(1), 4);
    assert_eq!(prev, Some(b"k0".to_vec()));
    assert_eq!(t.get(&keys[1], 0), Some(b"k1".as_slice()));
    assert!(t.delete(&keys[1], 5));
    assert_eq!(t.len(), 2);
}
