use crate::engine::kv::test_support::row_surrogate;
use crate::engine::kv::{KvBatchPutParams, RegisterIndexParams};

use super::*;

fn now() -> u64 {
    1_000_000
}

/// A write binding a row to `Surrogate::ZERO` is refused and stores
/// nothing, and a bound write of the same row succeeds.
#[test]
fn an_unbound_put_is_refused_and_writes_nothing() {
    let mut e = make_engine();
    let n = now();
    let params = KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "cache",
        key: b"k1",
        value: b"v1",
        ttl_ms: 0,
        now_ms: n,
        surrogate: Surrogate::ZERO,
    };
    assert!(e.put(params).is_err());
    assert!(e.get(0, 1, "cache", b"k1", n).is_none());

    let entries = vec![
        (b"a".to_vec(), b"1".to_vec()),
        (b"b".to_vec(), b"2".to_vec()),
    ];
    let refused = e.batch_put(KvBatchPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "cache",
        entries: &entries,
        entry_ttls_ms: &[],
        now_ms: n,
        surrogates: &[Surrogate::new(1), Surrogate::ZERO],
    });
    assert!(refused.is_err());
    assert!(
        e.get(0, 1, "cache", b"a", n).is_none(),
        "a refused batch writes no entry"
    );

    e.put(KvPutParams {
        surrogate: Surrogate::new(5),
        ..params
    })
    .expect("a bound put writes");
    assert_eq!(e.get(0, 1, "cache", b"k1", n), Some(b"v1".to_vec()));
}

/// A key and value over the row limit are refused by every write form,
/// and the stored row keeps its value.
#[test]
fn a_row_over_the_limit_is_refused_and_keeps_the_stored_value() {
    let mut e = make_engine();
    let n = now();
    let params = KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "cache",
        key: b"k1",
        value: b"v1",
        ttl_ms: 0,
        now_ms: n,
        surrogate: Surrogate::new(5),
    };
    e.put(params).expect("a row within the limit writes");
    // Two key bytes make the row one byte over the limit.
    let over = vec![0u8; nodedb_types::MAX_ROW_IMAGE_BYTES - 1];
    let refused = e
        .put(KvPutParams {
            value: &over,
            ..params
        })
        .expect_err("a row over the limit is refused");
    assert!(
        matches!(refused, KvWriteRefusal::RowTooLarge(_)),
        "{refused:?}"
    );
    let rewritten = e.rewrite_with_absolute_expiry(
        KvRewriteParams {
            database_id: 0,
            tenant_id: 1,
            collection: "cache",
            key: b"k1",
            value: &over,
            ttl_ms: 0,
            now_ms: n,
        },
        NO_EXPIRY,
    );
    assert!(rewritten.is_err(), "a rewrite over the limit is refused");

    let entries = vec![(b"a".to_vec(), b"1".to_vec()), (b"k1".to_vec(), over)];
    let batch = e.batch_put(KvBatchPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "cache",
        entries: &entries,
        entry_ttls_ms: &[],
        now_ms: n,
        surrogates: &[Surrogate::new(6), Surrogate::new(5)],
    });
    assert!(
        batch.is_err(),
        "a batch with a row over the limit is refused"
    );
    assert!(
        e.get(0, 1, "cache", b"a", n).is_none(),
        "a refused batch writes no entry"
    );
    assert_eq!(e.get(0, 1, "cache", b"k1", n), Some(b"v1".to_vec()));
}

fn make_engine() -> KvEngine {
    KvEngine::new(now(), 16, 0.75, 4, 64, 1000, 1024)
}

/// Helper: create a MessagePack-encoded JSON object value.
fn mp_obj(fields: &[(&str, &str)]) -> Vec<u8> {
    let obj: serde_json::Map<String, serde_json::Value> = fields
        .iter()
        .map(|(k, v)| (k.to_string(), serde_json::Value::String(v.to_string())))
        .collect();
    nodedb_types::json_to_msgpack(&serde_json::Value::Object(obj)).unwrap()
}

#[test]
fn basic_get_put_delete() {
    let mut e = make_engine();
    let n = now();

    assert!(e.get(0, 1, "cache", b"k1", n).is_none());

    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "cache",
        key: b"k1",
        value: b"v1",
        ttl_ms: 0,
        now_ms: n,
        surrogate: row_surrogate(b"k1"),
    })
    .expect("a bound row writes");
    assert_eq!(e.get(0, 1, "cache", b"k1", n).unwrap(), b"v1");

    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "cache",
        key: b"k1",
        value: b"v2",
        ttl_ms: 0,
        now_ms: n,
        surrogate: row_surrogate(b"k1"),
    })
    .expect("a bound row writes");
    assert_eq!(e.get(0, 1, "cache", b"k1", n).unwrap(), b"v2");

    assert_eq!(e.delete(0, 1, "cache", &[b"k1".to_vec()], n), 1);
    assert!(e.get(0, 1, "cache", b"k1", n).is_none());
}

#[test]
fn persist_removes_ttl() {
    let mut e = make_engine();
    let n = now();

    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "cache",
        key: b"k",
        value: b"v",
        ttl_ms: 3000,
        now_ms: n,
        surrogate: row_surrogate(b"k"),
    })
    .expect("a bound row writes");
    assert!(e.persist(0, 1, "cache", b"k", n));

    // Should never expire now.
    assert!(e.get(0, 1, "cache", b"k", n + 100_000).is_some());
}

#[test]
fn expire_sets_ttl() {
    let mut e = make_engine();
    let n = now();

    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "cache",
        key: b"k",
        value: b"v",
        ttl_ms: 0,
        now_ms: n,
        surrogate: row_surrogate(b"k"),
    })
    .expect("a bound row writes");
    assert!(e.get(0, 1, "cache", b"k", n + 100_000).is_some()); // No TTL.

    assert!(e.expire(0, 1, "cache", b"k", 2000, n));
    assert!(e.get(0, 1, "cache", b"k", n + 1999).is_some());
    assert!(e.get(0, 1, "cache", b"k", n + 2000).is_none()); // Expired.
}

#[test]
fn batch_get_and_put() {
    let mut e = make_engine();
    let n = now();

    let entries: Vec<(Vec<u8>, Vec<u8>)> = (0..5u8).map(|i| (vec![i], vec![i * 10])).collect();
    let surrogates: Vec<Surrogate> = entries.iter().map(|(key, _)| row_surrogate(key)).collect();
    let new_count = e
        .batch_put(KvBatchPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "c",
            entries: &entries,
            entry_ttls_ms: &[],
            now_ms: n,
            surrogates: &surrogates,
        })
        .expect("a bound batch writes");
    assert_eq!(new_count, 5);

    let keys: Vec<Vec<u8>> = (0..7u8).map(|i| vec![i]).collect();
    let results = e.batch_get(0, 1, "c", &keys, n);
    assert_eq!(results.len(), 7);
    assert_eq!(results[0], Some(vec![0]));
    assert_eq!(results[4], Some(vec![40]));
    assert!(results[5].is_none()); // Key 5 doesn't exist.
    assert!(results[6].is_none());
}

/// `batch_put` stores the surrogate passed for each entry (observable via
/// `get_with_surrogate`, the same accessor the clone-delegated read path
/// uses), exactly like a loop of single-key `put` calls.
#[test]
fn batch_put_stores_real_per_entry_surrogates() {
    let mut e = make_engine();
    let n = now();

    let entries: Vec<(Vec<u8>, Vec<u8>)> = (0..3u8).map(|i| (vec![i], vec![i * 10])).collect();
    let surrogates: Vec<Surrogate> = (1..=3u32).map(Surrogate::new).collect();
    let new_count = e
        .batch_put(KvBatchPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "c",
            entries: &entries,
            entry_ttls_ms: &[],
            now_ms: n,
            surrogates: &surrogates,
        })
        .expect("a bound batch writes");
    assert_eq!(new_count, 3);

    for (i, expected) in surrogates.iter().enumerate() {
        let key = &entries[i].0;
        let (value, stored_surrogate) = e
            .get_with_surrogate(0, 1, "c", key, n)
            .unwrap_or_else(|| panic!("entry {i} must be present"));
        assert_eq!(value, entries[i].1, "entry {i} value must round-trip");
        assert_eq!(
            stored_surrogate, *expected,
            "entry {i} must carry its assigned surrogate"
        );
    }
}

#[test]
fn tenant_isolation() {
    let mut e = make_engine();
    let n = now();

    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "c",
        key: b"k",
        value: b"t1",
        ttl_ms: 0,
        now_ms: n,
        surrogate: Surrogate::new(1),
    })
    .expect("a bound row writes");
    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 2,
        collection: "c",
        key: b"k",
        value: b"t2",
        ttl_ms: 0,
        now_ms: n,
        surrogate: Surrogate::new(2),
    })
    .expect("a bound row writes");

    assert_eq!(e.get(0, 1, "c", b"k", n).unwrap(), b"t1");
    assert_eq!(e.get(0, 2, "c", b"k", n).unwrap(), b"t2");
}

/// DELETE of a key whose TTL has elapsed but which the wheel has not reaped
/// yet. `KvHashTable::delete` succeeds regardless of expiry, so index
/// cleanup must not read the old field values through the
/// expiry-checking `get` — that returns `None` and strands the index
/// entries behind a DELETE that reported success.
#[test]
fn index_cleaned_on_delete_of_expired_key() {
    let mut e = make_engine();
    let n = now();

    e.register_index(RegisterIndexParams {
        database_id: 0,
        tenant_id: 1,
        collection: "sess",
        field: "region",
        field_position: 0,
        backfill: false,
        now_ms: n,
    })
    .expect("register index");
    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "sess",
        key: b"s1",
        value: &mp_obj(&[("region", "us")]),
        ttl_ms: 5000,
        now_ms: n,
        surrogate: row_surrogate(b"s1"),
    })
    .expect("a bound row writes");
    let us = nodedb_types::Value::String("us".into());
    assert_eq!(e.index_lookup_eq(0, 1, "sess", "region", &us).len(), 1);

    // No tick — the row is expired but still present.
    assert_eq!(e.delete(0, 1, "sess", &[b"s1".to_vec()], n + 5000), 1);
    assert!(
        e.index_lookup_eq(0, 1, "sess", "region", &us).is_empty(),
        "DELETE of an expired-pending-reap key must still clean the index"
    );
}

/// Repeated PUTs of existing keys update in place: one entry per key, and
/// a read returns the last value. Throughput lives in the KV benchmark,
/// never in a unit test, where machine load decides the outcome.
#[test]
fn updates_of_existing_keys_keep_one_entry_each() {
    let mut e = make_engine();
    let n = now();
    let keys: Vec<Vec<u8>> = (0..10_000u32).map(|i| i.to_be_bytes().to_vec()).collect();
    let value = [0u8; 64];

    for key in &keys {
        e.put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "b",
            key,
            value: &value,
            ttl_ms: 0,
            now_ms: n,
            surrogate: row_surrogate(key),
        })
        .expect("a bound row writes");
    }

    // 100K updates: every key is rewritten ten times, the last with its
    // own index as the value.
    let iters = 100_000u32;
    for i in 0..iters {
        let key = &keys[(i as usize) % keys.len()];
        let last = i >= iters - keys.len() as u32;
        let updated = i.to_be_bytes();
        e.put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "b",
            key,
            value: if last { &updated } else { &value },
            ttl_ms: 0,
            now_ms: n,
            surrogate: row_surrogate(key),
        })
        .expect("a bound row writes");
    }
    assert_eq!(e.collection_len(0, 1, "b"), keys.len());
    for (index, key) in keys.iter().enumerate() {
        let expected = (iters - keys.len() as u32 + index as u32).to_be_bytes();
        assert_eq!(
            e.get(0, 1, "b", key, n),
            Some(expected.to_vec()),
            "key {index}"
        );
    }
}

#[test]
fn expire_and_persist_refuse_expired_unreaped_key_and_keep_wheel_intact() {
    let mut e = make_engine();
    let n = now();

    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "cache",
        key: b"k",
        value: b"secret",
        ttl_ms: 500,
        now_ms: n,
        surrogate: row_surrogate(b"k"),
    })
    .expect("seed");
    assert_eq!(e.stats().expiry_queue_depth, 1);

    let after = n + 500;
    assert!(!e.expire(0, 1, "cache", b"k", 60_000, after));
    assert!(!e.persist(0, 1, "cache", b"k", after));
    assert!(e.get(0, 1, "cache", b"k", after).is_none());
    // Wheel entry must remain scheduled for replicated reap_due.
    assert_eq!(e.stats().expiry_queue_depth, 1);
    let due = e.collect_due_expiries(after + 100);
    assert_eq!(due, 1);
    assert!(e.reap_due(0, 1, "cache", b"k", n + 500).is_some());
    assert_eq!(e.collection_len(0, 1, "cache"), 0);
}

#[test]
fn persist_for_replay_recovers_committed_persist_after_original_ttl_elapsed() {
    let mut e = make_engine();
    let n = now();

    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "cache",
        key: b"k",
        value: b"v",
        ttl_ms: 500,
        now_ms: n,
        surrogate: row_surrogate(b"k"),
    })
    .expect("seed");
    assert!(e.persist_for_replay(0, 1, "cache", b"k"));
    assert_eq!(e.get(0, 1, "cache", b"k", n + 100_000), Some(b"v".to_vec()));
}
