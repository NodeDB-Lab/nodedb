use super::*;
use std::sync::Arc;

fn columnar(tenant_id: u64, collection: &str, segment_id: u64) -> SegmentKey {
    SegmentKey::Columnar {
        scope: CollectionScope::new(1, tenant_id, collection),
        segment_id,
    }
}

#[test]
fn first_strike_returns_ok() {
    let reg = QuarantineRegistry::new();
    assert!(
        reg.record_failure(columnar(1, "coll", 1), "crc error")
            .is_ok()
    );
}

#[test]
fn second_strike_returns_quarantined() {
    let reg = QuarantineRegistry::new();
    let k = columnar(1, "coll", 1);
    reg.record_failure(k.clone(), "crc error").unwrap();
    let err = reg.record_failure(k, "crc error").unwrap_err();
    assert!(matches!(err, QuarantineError::SegmentQuarantined { .. }));
}

#[test]
fn success_clears_strikes() {
    let reg = QuarantineRegistry::new();
    let k = columnar(1, "coll", 2);
    reg.record_failure(k.clone(), "crc error").unwrap();
    reg.record_success(&k);
    assert!(reg.record_failure(k, "crc error").is_ok());
}

#[test]
fn quarantined_stays_quarantined_after_success_attempt() {
    let reg = QuarantineRegistry::new();
    let k = columnar(1, "coll", 3);
    reg.record_failure(k.clone(), "crc").unwrap();
    reg.record_failure(k.clone(), "crc").unwrap_err();
    reg.record_success(&k);
    let err = reg.record_failure(k, "crc").unwrap_err();
    assert!(matches!(err, QuarantineError::SegmentQuarantined { .. }));
}

#[test]
fn concurrent_claims_only_one_quarantine() {
    let reg = Arc::new(QuarantineRegistry::new());
    let k = SegmentKey::Raft {
        group_id: 1,
        last_included_index: 4,
    };
    reg.record_failure(k.clone(), "first").unwrap();

    let reg1 = Arc::clone(&reg);
    let k1 = k.clone();
    let reg2 = Arc::clone(&reg);
    let k2 = k.clone();
    let t1 = std::thread::spawn(move || reg1.record_failure(k1, "second"));
    let t2 = std::thread::spawn(move || reg2.record_failure(k2, "second"));
    let r1 = t1.join().unwrap();
    let r2 = t2.join().unwrap();

    assert!(r1.is_err() && r2.is_err());
    assert_eq!(reg.quarantined_snapshot().len(), 1);
}

#[test]
fn tenants_with_same_collection_and_segment_are_separate() {
    let reg = QuarantineRegistry::new();
    let a = columnar(10, "orders", 1);
    let b = columnar(11, "orders", 1);
    reg.record_failure(a.clone(), "crc").unwrap();
    reg.record_failure(a.clone(), "crc").unwrap_err();

    assert!(reg.is_quarantined(&a));
    assert!(!reg.is_quarantined(&b));
    // Tenant B's first failure is its own first strike.
    assert!(reg.record_failure(b, "crc").is_ok());
    assert_eq!(reg.active_counts().len(), 1);
}

fn quarantine(reg: &QuarantineRegistry, key: &SegmentKey) {
    reg.record_failure(key.clone(), "crc").unwrap();
    reg.record_failure(key.clone(), "crc").unwrap_err();
    assert!(reg.is_quarantined(key));
}

/// A recreated segment id starts with no strikes once its key is released.
#[test]
fn a_released_key_starts_clean() {
    let reg = QuarantineRegistry::new();
    let k = columnar(1, "coll", 1);
    quarantine(&reg, &k);

    reg.release(&k);

    assert!(!reg.is_quarantined(&k));
    assert!(reg.quarantined_snapshot().is_empty());
    assert!(reg.active_counts().is_empty());
    assert!(reg.record_failure(k, "crc").is_ok(), "a fresh first strike");
}

#[test]
fn a_collection_engine_release_keeps_other_engines_and_collections() {
    let reg = QuarantineRegistry::new();
    let scope = CollectionScope::new(1, 7, "orders");
    let segment = columnar(7, "orders", 1);
    let partition = SegmentKey::Timeseries {
        scope: scope.clone(),
        partition: "ts-1".to_string(),
    };
    let other = columnar(7, "other", 1);
    quarantine(&reg, &segment);
    quarantine(&reg, &partition);
    quarantine(&reg, &other);

    reg.release_collection_engine(QuarantineEngine::Columnar, &scope);

    assert!(!reg.is_quarantined(&segment));
    assert!(reg.is_quarantined(&partition));
    assert!(reg.is_quarantined(&other));

    reg.release_collection(&scope);

    assert!(!reg.is_quarantined(&partition));
    assert!(reg.is_quarantined(&other));
}

#[test]
fn a_tenant_release_keeps_other_tenants() {
    let reg = QuarantineRegistry::new();
    let released = columnar(7, "a", 1);
    let kept = columnar(8, "a", 1);
    quarantine(&reg, &released);
    quarantine(&reg, &kept);

    reg.release_tenant(1, 7);

    assert!(!reg.is_quarantined(&released));
    assert!(reg.is_quarantined(&kept));
}

/// Adopting a snapshot at an index unblocks older chunks of the group, and
/// no chunk of a newer index or another group.
#[test]
fn a_raft_release_stops_at_the_index_and_the_group() {
    let reg = QuarantineRegistry::new();
    let chunk = |group_id, last_included_index| SegmentKey::Raft {
        group_id,
        last_included_index,
    };
    for key in [chunk(1, 4), chunk(1, 9), chunk(2, 4)] {
        quarantine(&reg, &key);
    }

    reg.release_raft_through(1, 5);

    assert!(!reg.is_quarantined(&chunk(1, 4)));
    assert!(reg.is_quarantined(&chunk(1, 9)));
    assert!(reg.is_quarantined(&chunk(2, 4)));
}

/// A clean read forgets pending strikes, so one transient failure per
/// segment does not fill the registry.
#[test]
fn a_clean_read_drops_the_record_of_a_pending_strike() {
    let reg = QuarantineRegistry::new();
    let k = columnar(1, "coll", 1);
    reg.record_failure(k.clone(), "crc").unwrap();
    reg.record_success(&k);
    assert!(reg.entries.read().unwrap().is_empty());
}

/// The registry never holds more than its bound. A new key evicts a
/// pending strike first, so every quarantine survives while one exists.
#[test]
fn the_registry_is_bounded_and_evicts_pending_strikes_first() {
    let reg = QuarantineRegistry::new();
    let held = columnar(1, "held", 1);
    quarantine(&reg, &held);
    for id in 0..(MAX_RECORDS as u64 + 16) {
        reg.record_failure(columnar(1, "pending", id), "crc")
            .unwrap();
        assert!(reg.entries.read().unwrap().len() <= MAX_RECORDS);
    }
    assert!(reg.is_quarantined(&held));
}

/// With only quarantines held, the oldest one leaves.
#[test]
fn at_the_bound_the_oldest_quarantine_leaves() {
    let reg = QuarantineRegistry::new();
    {
        let mut entries = reg.entries.write().unwrap();
        for id in 0..MAX_RECORDS as u64 {
            entries.insert(
                columnar(1, "held", id),
                QuarantineRecord {
                    strikes: 2,
                    last_error: String::new(),
                    quarantined_at_ms: Some(100 + id),
                },
            );
        }
    }
    reg.record_failure(columnar(1, "new", 1), "crc").unwrap();

    assert!(!reg.is_quarantined(&columnar(1, "held", 0)));
    assert!(reg.is_quarantined(&columnar(1, "held", 1)));
    assert_eq!(reg.entries.read().unwrap().len(), MAX_RECORDS);
}
