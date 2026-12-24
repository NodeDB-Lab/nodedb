use nodedb_mem::{EngineLimits, GovernorConfig};

use super::*;
use crate::engine::kv::KvPutParams;
use crate::engine::kv::test_support::row_surrogate;

fn governor(limit: usize) -> Arc<MemoryGovernor> {
    Arc::new(
        MemoryGovernor::new(GovernorConfig {
            global_ceiling: limit * EngineId::ALL.len(),
            engine_limits: EngineLimits::uniform(limit),
        })
        .expect("valid governor config"),
    )
}

fn put(e: &mut KvEngine, key: &[u8], value: &[u8]) {
    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "c",
        key,
        value,
        ttl_ms: 0,
        now_ms: 1_000,
        surrogate: row_surrogate(key),
    })
    .expect("a bound row writes");
}

#[test]
fn writes_charge_the_governor_and_a_dropped_table_releases() {
    let gov = governor(1 << 30);
    let mut e = KvEngine::new(1_000, 16, 0.75, 4, 64, 1_000, 1_024);
    e.attach_governor(Arc::clone(&gov));
    assert_eq!(gov.budget(EngineId::Kv).allocated(), 0);
    put(&mut e, b"k", b"v");
    assert!(gov.budget(EngineId::Kv).allocated() > 0);
    e.purge_collection(0, 1, "c");
    assert_eq!(
        gov.budget(EngineId::Kv).allocated(),
        0,
        "a dropped table releases"
    );
}

#[test]
fn an_exhausted_budget_refuses_new_table_before_allocation() {
    let gov = governor(1);
    let mut e = KvEngine::new(1_000, 16, 0.75, 4, 64, 1_000, 1_024);
    e.attach_governor(Arc::clone(&gov));
    let err = e
        .put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "c",
            key: b"k",
            value: b"v",
            ttl_ms: 0,
            now_ms: 1_000,
            surrogate: row_surrogate(b"k"),
        })
        .expect_err("1-byte engine budget must refuse before allocation");
    assert!(matches!(
        err,
        crate::engine::kv::KvWriteRefusal::MemoryQuotaExceeded(_)
    ));
    assert_eq!(gov.budget(EngineId::Kv).allocated(), 0);
    assert!(e.tables.is_empty());
}

#[test]
fn tenant_quota_rejects_new_table_without_affecting_other_tenant_and_releases_on_drop() {
    let gov = governor(1 << 26); // 64 MiB shared engine budget
    let db = DatabaseId::new(0);
    let mut e = KvEngine::new(1_000, 16, 0.75, 4, 64, 1_000, 1_024);
    e.attach_governor(Arc::clone(&gov));

    let table_bytes = e.initial_table_bytes();
    // Cap tenant 1 so one table fits, a second does not.
    gov.set_tenant_budget(db, TenantId::new(1), table_bytes + 1024);

    put(&mut e, b"k1", b"v1");
    assert_eq!(e.tables.len(), 1);
    assert!(gov.is_tenant_over_budget(db, TenantId::new(1), table_bytes));

    let err = e
        .put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "c2",
            key: b"k2",
            value: b"v2",
            ttl_ms: 0,
            now_ms: 1_000,
            surrogate: row_surrogate(b"k2"),
        })
        .expect_err("second table must exceed tenant 1 quota");
    assert!(matches!(
        err,
        crate::engine::kv::KvWriteRefusal::MemoryQuotaExceeded(_)
    ));
    assert_eq!(e.tables.len(), 1, "rejected table must not be allocated");

    // Tenant 2 is unaffected.
    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 2,
        collection: "other",
        key: b"k",
        value: b"v",
        ttl_ms: 0,
        now_ms: 1_000,
        surrogate: row_surrogate(b"k"),
    })
    .expect("tenant 2 must succeed");
    assert_eq!(e.tables.len(), 2);

    // Dropping tenant 1's table frees its budget so it can create c2.
    e.purge_collection(0, 1, "c");
    assert!(!gov.is_tenant_over_budget(db, TenantId::new(1), table_bytes));
    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "c2",
        key: b"k2",
        value: b"v2",
        ttl_ms: 0,
        now_ms: 1_000,
        surrogate: row_surrogate(b"k2"),
    })
    .expect("tenant 1 can create a new table after purge");
    assert_eq!(e.tables.len(), 2);
}

#[test]
fn initial_table_bytes_matches_fresh_table_mem_usage() {
    let e = KvEngine::new(1_000, 16, 0.75, 4, 64, 1_000, 1_024);
    let fresh = crate::engine::kv::hash_table::KvHashTable::new(16, 0.75, 4, 64);
    assert_eq!(e.initial_table_bytes(), fresh.mem_usage());
}

/// A row's bytes under collection `collection`.
fn put_in(e: &mut KvEngine, collection: &str, key: &[u8], value: &[u8]) {
    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection,
        key,
        value,
        ttl_ms: 0,
        now_ms: 1_000,
        surrogate: row_surrogate(key),
    })
    .unwrap_or_else(|e| panic!("write to {collection}: {e:?}"));
}

/// One-row tables spend little of the KV budget. The budget is 2% of 1 GiB,
/// the default share. Mutation: raise the default capacity to 16384 slots, or
/// give each slab tier its slots at creation, and a table before the 40th is
/// refused.
#[test]
fn forty_one_row_tables_fit_the_default_share_of_one_gib() {
    let gov = governor((1 << 30) / 50);
    let tuning = nodedb_types::config::tuning::KvTuning::default();
    let mut e = KvEngine::from_tuning(1_000, &tuning);
    e.attach_governor(Arc::clone(&gov));
    for i in 0..40 {
        put_in(&mut e, &format!("c{i}"), b"k", b"v");
    }
    assert_eq!(e.tables.len(), 40);
    assert!(!e.is_over_budget());
}

/// Overflow memory taken after the first write reaches the charge. Mutation:
/// skip the recharge after a put, and the charge stays at the slot array.
#[test]
fn slab_growth_after_the_first_write_is_charged() {
    let gov = governor(1 << 30);
    let mut e = KvEngine::new(1_000, 16, 0.75, 4, 64, 1_000, 1_024);
    e.attach_governor(Arc::clone(&gov));
    put(&mut e, b"small", b"v");
    let before = gov.budget(EngineId::Kv).allocated();
    put(&mut e, b"large", &[7u8; 4096]);
    let after = gov.budget(EngineId::Kv).allocated();
    assert!(after >= before + 64 * 4096, "{before} -> {after}");
}

/// A table at the default capacity doubles past 192 rows and keeps every key,
/// inline and overflow, through each migration.
#[test]
fn a_default_table_reads_every_key_while_it_doubles() {
    let tuning = nodedb_types::config::tuning::KvTuning::default();
    let mut e = KvEngine::from_tuning(1_000, &tuning);
    let value = |i: u32| vec![(i % 251) as u8; if i.is_multiple_of(2) { 8 } else { 300 }];
    for i in 0..1_000u32 {
        put(&mut e, &i.to_be_bytes(), &value(i));
        if [192, 193, 194, 220, 385, 999].contains(&i) {
            for j in 0..=i {
                assert_eq!(
                    e.get(0, 1, "c", &j.to_be_bytes(), 1_000).as_deref(),
                    Some(value(j).as_slice()),
                    "key {j} after {i}"
                );
            }
        }
    }
}
