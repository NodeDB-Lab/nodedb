// SPDX-License-Identifier: BUSL-1.1

//! Tests for `KvEngine::atomic_put` overwriting an expired-but-unreaped entry.
//!
//! Ensures stale secondary-index entries and old expiry-wheel entries are
//! cleaned up, expired TTLs are never revived on `ttl_ms == 0`, and live
//! overwrites still preserve remaining TTL.

use nodedb_physical::physical_plan::{KvCounterShape, KvTtlMode};
use nodedb_types::{Value, json_to_msgpack};
use serde_json::json;

use super::super::engine::KvEngine;
use super::super::engine_index::RegisterIndexParams;
use super::super::engine_write::KvPutParams;
use super::types::{AtomicKeyCtx, IncrStep, admit_any};
use crate::engine::kv::test_support::row_surrogate;

fn make_engine() -> KvEngine {
    KvEngine::new(1000, 16, 0.75, 4, 64, 1000, 1024)
}

fn msgpack_doc(doc: serde_json::Value) -> Vec<u8> {
    json_to_msgpack(&doc).expect("encode json to msgpack")
}

fn seed_expired_indexed_row(engine: &mut KvEngine, collection: &str, key: &[u8]) {
    let queued = engine.stats().expiry_queue_depth;
    engine
        .register_index(RegisterIndexParams {
            database_id: 0,
            tenant_id: 1,
            collection,
            field: "tag",
            field_position: 0,
            backfill: true,
            now_ms: 1000,
        })
        .expect("register tag index");
    engine
        .register_index(RegisterIndexParams {
            database_id: 0,
            tenant_id: 1,
            collection,
            field: "score",
            field_position: 1,
            backfill: true,
            now_ms: 1000,
        })
        .expect("register score index");

    let initial = msgpack_doc(json!({ "tag": "stale", "score": 10 }));
    engine
        .put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection,
            key,
            value: &initial,
            ttl_ms: 500,
            now_ms: 1000,
            surrogate: row_surrogate(key),
        })
        .expect("seed put");
    assert_eq!(engine.stats().expiry_queue_depth, queued + 1);
    assert_eq!(
        engine.index_lookup_eq(0, 1, collection, "tag", &Value::String("stale".into())),
        vec![key.to_vec()]
    );
    // At t = 2000 the key is expired (expire_at = 1500) and NOT reaped yet.
    assert!(engine.get(0, 1, collection, key, 2000).is_none());
    assert_eq!(engine.stats().expiry_queue_depth, queued + 1);
}

#[test]
fn getset_over_expired_unreaped_cleans_index_and_wheel_without_reviving_ttl() {
    let mut engine = make_engine();
    let key = b"k1";
    seed_expired_indexed_row(&mut engine, "items", key);

    let replacement = msgpack_doc(json!({ "tag": "fresh", "score": 42 }));
    let res = engine
        .getset(
            AtomicKeyCtx {
                database_id: 0,
                tenant_id: 1,
                collection: "items",
                key,
                now_ms: 2000,
                surrogate: row_surrogate(key),
            },
            &replacement,
            &admit_any,
            None,
        )
        .expect("getset");
    assert!(res.old.is_none());
    assert!(
        engine
            .index_lookup_eq(0, 1, "items", "tag", &Value::String("stale".into()))
            .is_empty(),
        "stale secondary-index entry must be removed"
    );
    assert!(
        engine
            .index_lookup_eq(0, 1, "items", "score", &Value::Integer(10))
            .is_empty(),
        "stale numeric secondary-index entry must be removed"
    );
    assert_eq!(
        engine.index_lookup_eq(0, 1, "items", "tag", &Value::String("fresh".into())),
        vec![key.to_vec()]
    );
    assert_eq!(
        engine.stats().expiry_queue_depth,
        0,
        "expired wheel entry must be cancelled"
    );
    assert_eq!(
        engine.get_ttl_ms(0, 1, "items", key, 2000),
        Some(-1),
        "expired TTL must not be revived"
    );
    assert_eq!(engine.stats().total_entries, 1);
}

#[test]
fn cas_over_expired_unreaped_cleans_index_and_wheel() {
    let mut engine = make_engine();
    let key = b"k_cas";
    seed_expired_indexed_row(&mut engine, "items", key);

    let replacement = msgpack_doc(json!({ "tag": "swapped", "score": 99 }));
    let res = engine
        .cas(
            AtomicKeyCtx {
                database_id: 0,
                tenant_id: 1,
                collection: "items",
                key,
                now_ms: 2000,
                surrogate: row_surrogate(key),
            },
            b"",
            &replacement,
            &admit_any,
            None,
        )
        .expect("cas");
    assert!(res.written.is_some());
    assert!(res.current_value.is_none());
    assert!(
        engine
            .index_lookup_eq(0, 1, "items", "tag", &Value::String("stale".into()))
            .is_empty()
    );
    assert_eq!(
        engine.index_lookup_eq(0, 1, "items", "tag", &Value::String("swapped".into())),
        vec![key.to_vec()]
    );
    assert_eq!(engine.stats().expiry_queue_depth, 0);
    assert_eq!(engine.get_ttl_ms(0, 1, "items", key, 2000), Some(-1));
}

#[test]
fn incr_and_incr_float_over_expired_unreaped_clean_index_and_wheel() {
    let mut engine = make_engine();
    let k_int = b"k_int";
    seed_expired_indexed_row(&mut engine, "counters", k_int);

    let shape = KvCounterShape::Typed {
        column: Some("score".to_string()),
        template: msgpack_doc(json!({ "tag": "reborn" })),
    };
    let inc = engine
        .incr_step(
            AtomicKeyCtx {
                database_id: 0,
                tenant_id: 1,
                collection: "counters",
                key: k_int,
                now_ms: 2000,
                surrogate: row_surrogate(k_int),
            },
            IncrStep {
                delta: 7,
                ttl_ms: 3000,
                ttl_mode: KvTtlMode::OnCreate,
                shape: &shape,
            },
            &admit_any,
            None,
        )
        .expect("incr_step");
    assert_eq!(inc.value, 7);
    assert!(
        engine
            .index_lookup_eq(0, 1, "counters", "tag", &Value::String("stale".into()))
            .is_empty()
    );
    assert_eq!(
        engine.index_lookup_eq(0, 1, "counters", "tag", &Value::String("reborn".into())),
        vec![k_int.to_vec()]
    );
    assert_eq!(
        engine.stats().expiry_queue_depth,
        1,
        "old wheel slot must be cancelled so only the new TTL remains"
    );
    assert_eq!(engine.get_ttl_ms(0, 1, "counters", k_int, 2000), Some(3000));

    // Also check incr_float over an expired-but-unreaped row.
    let k_flt = b"k_flt";
    seed_expired_indexed_row(&mut engine, "floats", k_flt);
    let fshape = KvCounterShape::Typed {
        column: Some("score".to_string()),
        template: msgpack_doc(json!({ "tag": "reborn_f" })),
    };
    let finc = engine
        .incr_float(
            AtomicKeyCtx {
                database_id: 0,
                tenant_id: 1,
                collection: "floats",
                key: k_flt,
                now_ms: 2000,
                surrogate: row_surrogate(k_flt),
            },
            "2.5",
            &fshape,
            &admit_any,
            None,
        )
        .expect("incr_float");
    assert!((finc.value - 2.5).abs() < 1e-9);
    assert!(
        engine
            .index_lookup_eq(0, 1, "floats", "tag", &Value::String("stale".into()))
            .is_empty()
    );
    assert_eq!(
        engine.index_lookup_eq(0, 1, "floats", "tag", &Value::String("reborn_f".into())),
        vec![k_flt.to_vec()]
    );
    assert_eq!(engine.get_ttl_ms(0, 1, "floats", k_flt, 2000), Some(-1));
    // Only k_int's new wheel slot remains.
    assert_eq!(engine.stats().expiry_queue_depth, 1);
}

#[test]
fn getset_over_live_key_preserves_remaining_ttl_and_updates_index() {
    let mut engine = make_engine();
    let key = b"k_live";
    seed_expired_indexed_row(&mut engine, "items", key);

    // `GETSET` swaps the string column of a typed row.
    let updated = b"live2";
    let res = engine
        .getset(
            AtomicKeyCtx {
                database_id: 0,
                tenant_id: 1,
                collection: "items",
                key,
                now_ms: 1200,
                surrogate: row_surrogate(key),
            },
            updated,
            &admit_any,
            None,
        )
        .expect("live getset");
    assert!(res.old.is_some());
    assert_eq!(engine.get_ttl_ms(0, 1, "items", key, 1200), Some(300));
    assert_eq!(engine.stats().expiry_queue_depth, 1);
    assert!(
        engine
            .index_lookup_eq(0, 1, "items", "tag", &Value::String("stale".into()))
            .is_empty()
    );
    assert_eq!(
        engine.index_lookup_eq(0, 1, "items", "tag", &Value::String("live2".into())),
        vec![key.to_vec()]
    );
}
