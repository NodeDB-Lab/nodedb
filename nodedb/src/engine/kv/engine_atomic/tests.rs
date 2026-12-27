// SPDX-License-Identifier: BUSL-1.1

use nodedb_physical::physical_plan::{KvCounterShape, KvTtlMode};
use nodedb_types::Surrogate;

use super::super::engine::KvEngine;
use super::super::engine_write::KvPutParams;
use super::types::*;
use crate::bridge::envelope::CounterFault;
use crate::engine::kv::test_support::row_surrogate;

static RAW: KvCounterShape = KvCounterShape::Raw;

/// A raw-shaped `INCR` step.
fn step(delta: i64, ttl_ms: u64) -> IncrStep<'static> {
    IncrStep {
        delta,
        ttl_ms,
        ttl_mode: KvTtlMode::from_ttl_ms(ttl_ms),
        shape: &RAW,
    }
}

fn make_engine() -> KvEngine {
    KvEngine::new(1000, 16, 0.75, 4, 64, 1000, 1024)
}

/// Build a key context for tests (database 0, tenant 1, now_ms 1000).
fn ctx<'a>(collection: &'a str, key: &'a [u8]) -> AtomicKeyCtx<'a> {
    AtomicKeyCtx {
        database_id: 0,
        tenant_id: 1,
        collection,
        key,
        now_ms: 1000,
        surrogate: row_surrogate(key),
    }
}

/// An atomic that binds its row to `Surrogate::ZERO` is refused and
/// writes nothing.
#[test]
fn an_unbound_atomic_is_refused_and_writes_nothing() {
    let mut engine = make_engine();
    let unbound = AtomicKeyCtx {
        surrogate: Surrogate::ZERO,
        ..ctx("counters", b"hits")
    };
    let result = engine.incr(unbound, 1, 0, &RAW, &admit_any, None);
    assert!(matches!(result, Err(AtomicError::Unbound(_))));
    assert!(engine.get(0, 1, "counters", b"hits", 1000).is_none());
}

#[test]
fn incr_new_key() {
    let mut engine = make_engine();
    let result = engine
        .incr(ctx("counters", b"hits"), 10, 0, &RAW, &admit_any, None)
        .expect("incr");
    assert_eq!(result.value, 10);
    assert_eq!(result.written, b"10".to_vec());
    assert_eq!(
        engine.get(0, 1, "counters", b"hits", 1000).as_deref(),
        Some(b"10".as_slice()),
        "the engine stores exactly the bytes it returns"
    );
}

#[test]
fn incr_existing_key() {
    let mut engine = make_engine();
    engine
        .incr(ctx("counters", b"hits"), 10, 0, &RAW, &admit_any, None)
        .unwrap();
    let result = engine.incr(ctx("counters", b"hits"), 5, 0, &RAW, &admit_any, None);
    assert_eq!(result.expect("incr").value, 15);
}

#[test]
fn incr_negative_delta() {
    let mut engine = make_engine();
    engine
        .incr(ctx("counters", b"gold"), 100, 0, &RAW, &admit_any, None)
        .unwrap();
    let result = engine.incr(ctx("counters", b"gold"), -30, 0, &RAW, &admit_any, None);
    assert_eq!(result.expect("incr").value, 70);
}

/// The increment is computed inside the engine, so the gate is the only
/// place the resulting row can be decided — and a refusal must leave the
/// stored value exactly as it was.
#[test]
fn a_refused_increment_writes_nothing() {
    let mut engine = make_engine();
    engine
        .incr(ctx("counters", b"hits"), 7, 0, &RAW, &admit_any, None)
        .unwrap();

    let deny = |_: &[u8]| -> Result<Option<Vec<u8>>, AtomicError> {
        Err(AtomicError::Rejected(Box::new(
            crate::Error::RejectedAuthz {
                tenant_id: crate::types::TenantId::new(1),
                resource: "test".into(),
            },
        )))
    };
    let result = engine.incr(ctx("counters", b"hits"), 5, 0, &RAW, &deny, None);
    assert!(matches!(result, Err(AtomicError::Rejected(_))));

    let stored = engine
        .get(0, 1, "counters", b"hits", 1000)
        .expect("the refused increment must leave the prior row in place");
    assert_eq!(
        stored,
        b"7".to_vec(),
        "a refused increment must not be applied"
    );
}

/// The gate's fitted image is what the engine stores, and the counter
/// value it returns is the fitted one.
#[test]
fn a_fitted_image_is_stored_and_reported() {
    let mut engine = make_engine();
    let round = |_: &[u8]| -> Result<Option<Vec<u8>>, AtomicError> { Ok(Some(b"1.01".to_vec())) };
    let result = engine
        .incr_float(ctx("scores", b"price"), "1.005", &RAW, &round, None)
        .expect("fitted");
    assert_eq!(result.written, b"1.01".to_vec());
    assert_eq!(result.value, 1.01);
    assert_eq!(
        engine.get(0, 1, "scores", b"price", 1000).as_deref(),
        Some(b"1.01".as_slice())
    );
}

/// A declared-rule refusal stores nothing for every atomic.
#[test]
fn a_declared_refusal_writes_nothing() {
    let mut engine = make_engine();
    engine
        .incr(ctx("counters", b"hits"), 7, 0, &RAW, &admit_any, None)
        .expect("seed");
    let refuse = |_: &[u8]| -> Result<Option<Vec<u8>>, AtomicError> {
        Err(AtomicError::Declared(Box::new(
            crate::Error::NumericValueOutOfRange {
                detail: "test".into(),
            },
        )))
    };
    assert!(matches!(
        engine.incr(ctx("counters", b"hits"), 1, 0, &RAW, &refuse, None),
        Err(AtomicError::Declared(_))
    ));
    assert!(matches!(
        engine.incr_float(ctx("counters", b"hits"), "1", &RAW, &refuse, None),
        Err(AtomicError::Declared(_))
    ));
    assert!(matches!(
        engine.cas(ctx("counters", b"hits"), b"7", b"9", &refuse, None),
        Err(AtomicError::Declared(_))
    ));
    assert!(matches!(
        engine.getset(ctx("counters", b"hits"), b"9", &refuse, None),
        Err(AtomicError::Declared(_))
    ));
    assert_eq!(
        engine.get(0, 1, "counters", b"hits", 1000).as_deref(),
        Some(b"7".as_slice())
    );
}

#[test]
fn incr_overflow() {
    let mut engine = make_engine();
    // Set to MAX.
    let bytes = i64::MAX.to_string().into_bytes();
    engine
        .put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "counters",
            key: b"max",
            value: &bytes,
            ttl_ms: 0,
            now_ms: 1000,
            surrogate: row_surrogate(b"seeded"),
        })
        .expect("a bound row writes");
    let result = engine.incr(ctx("counters", b"max"), 1, 0, &RAW, &admit_any, None);
    assert!(matches!(
        result,
        Err(AtomicError::Counter(CounterFault::IntegerOverflow))
    ));
}

#[test]
fn incr_on_raw_text_that_is_not_an_integer_is_refused() {
    let mut engine = make_engine();
    let bytes = b"hello".to_vec();
    engine
        .put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "counters",
            key: b"str",
            value: &bytes,
            ttl_ms: 0,
            now_ms: 1000,
            surrogate: row_surrogate(b"seeded"),
        })
        .expect("a bound row writes");
    let result = engine.incr(ctx("counters", b"str"), 1, 0, &RAW, &admit_any, None);
    assert!(matches!(
        result,
        Err(AtomicError::Counter(CounterFault::NotAnInteger))
    ));
}

#[test]
fn incr_with_ttl_new_key() {
    let mut engine = make_engine();
    engine
        .incr(
            ctx("counters", b"daily"),
            1,
            86_400_000,
            &RAW,
            &admit_any,
            None,
        )
        .unwrap();
    let ttl = engine.get_ttl_ms(0, 1, "counters", b"daily", 1000);
    assert!(ttl.is_some());
    assert!(ttl.unwrap() > 0);
}

/// A TTL whose remaining milliseconds pass `i64::MAX` reads back as
/// `i64::MAX`, never as a negative value.
#[test]
fn a_ttl_past_i64_reads_back_saturated() {
    let mut engine = make_engine();
    engine
        .incr(ctx("counters", b"far"), 1, u64::MAX, &RAW, &admit_any, None)
        .unwrap();
    let ttl = engine.get_ttl_ms(0, 1, "counters", b"far", 1000);
    assert_eq!(ttl, Some(i64::MAX));
}

#[test]
fn incr_preserves_ttl_when_zero() {
    let mut engine = make_engine();
    // Set key with TTL.
    let bytes = b"50".to_vec();
    engine
        .put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "counters",
            key: b"temp",
            value: &bytes,
            ttl_ms: 5000,
            now_ms: 1000,
            surrogate: row_surrogate(b"seeded"),
        })
        .expect("a bound row writes");
    // Incr with ttl_ms=0 should preserve existing TTL.
    engine
        .incr(ctx("counters", b"temp"), 10, 0, &RAW, &admit_any, None)
        .unwrap();
    let ttl = engine.get_ttl_ms(0, 1, "counters", b"temp", 1000);
    assert!(ttl.is_some());
    assert!(ttl.unwrap() > 0);
}

#[test]
fn incr_with_absolute_expiry_installs_recorded_instant_not_now_plus_ttl() {
    let mut engine = make_engine();
    // now_ms in `ctx()` is 1000; a live derivation would install
    // 1000 + 5000 = 6000. Passing an explicit absolute instant must
    // override that derivation entirely.
    engine
        .incr_with_absolute_expiry(
            ctx("counters", b"daily"),
            step(1, 5_000),
            1_000_000,
            &admit_any,
            None,
        )
        .unwrap();
    let ttl = engine.get_ttl_ms(0, 1, "counters", b"daily", 1000);
    assert_eq!(
        ttl,
        Some(1_000_000 - 1000),
        "must install the caller-supplied absolute instant verbatim, not now_ms + ttl_ms"
    );
}

#[test]
fn incr_with_absolute_expiry_and_zero_ttl_still_preserves_existing_expiry() {
    let mut engine = make_engine();
    let bytes = b"50".to_vec();
    engine
        .put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "counters",
            key: b"temp",
            value: &bytes,
            ttl_ms: 5000,
            now_ms: 1000,
            surrogate: row_surrogate(b"seeded"),
        })
        .expect("a bound row writes");
    let ttl_before = engine.get_ttl_ms(0, 1, "counters", b"temp", 1000);

    // ttl_ms == 0 must ignore the supplied absolute instant and preserve
    // the existing expiry exactly as `incr` does.
    engine
        .incr_with_absolute_expiry(
            ctx("counters", b"temp"),
            step(10, 0),
            999_999_999,
            &admit_any,
            None,
        )
        .unwrap();
    let ttl_after = engine.get_ttl_ms(0, 1, "counters", b"temp", 1000);
    assert_eq!(
        ttl_before, ttl_after,
        "ttl_ms == 0 must preserve the existing expiry, ignoring expire_override"
    );
}

#[test]
fn incr_float_new_key() {
    let mut engine = make_engine();
    let result = engine
        .incr_float(ctx("scores", b"dmg"), "3.125", &RAW, &admit_any, None)
        .expect("incr_float");
    assert!((result.value - 3.125).abs() < f64::EPSILON);
    assert_eq!(result.written, b"3.125".to_vec());
}

#[test]
fn incr_float_existing() {
    let mut engine = make_engine();
    engine
        .incr_float(ctx("scores", b"dmg"), "3.0", &RAW, &admit_any, None)
        .unwrap();
    let result = engine
        .incr_float(ctx("scores", b"dmg"), "1.5", &RAW, &admit_any, None)
        .expect("incr_float");
    assert!((result.value - 4.5).abs() < f64::EPSILON);
    assert_eq!(result.written, b"4.5".to_vec());
}

#[test]
fn incr_float_infinity_rejected() {
    let mut engine = make_engine();
    let bytes_text = f64::MAX.to_string();
    let bytes = bytes_text.clone().into_bytes();
    engine
        .put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "scores",
            key: b"big",
            value: &bytes,
            ttl_ms: 0,
            now_ms: 1000,
            surrogate: row_surrogate(b"seeded"),
        })
        .expect("a bound row writes");
    let result = engine.incr_float(ctx("scores", b"big"), &bytes_text, &RAW, &admit_any, None);
    assert!(matches!(
        result,
        Err(AtomicError::Counter(CounterFault::NonFinite))
    ));
}

#[test]
fn cas_create_if_not_exists() {
    let mut engine = make_engine();
    let result = engine
        .cas(ctx("state", b"player1"), b"", b"idle", &admit_any, None)
        .expect("cas");
    assert!(result.success());
    assert!(result.current_value.is_none());
    // Verify key was created.
    let val = engine.get(0, 1, "state", b"player1", 1000);
    assert_eq!(val.as_deref(), Some(b"idle".as_slice()));
}

#[test]
fn cas_success() {
    let mut engine = make_engine();
    engine
        .put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "state",
            key: b"p1",
            value: b"idle",
            ttl_ms: 0,
            now_ms: 1000,
            surrogate: row_surrogate(b"seeded"),
        })
        .expect("a bound row writes");
    let result = engine
        .cas(ctx("state", b"p1"), b"idle", b"in_match", &admit_any, None)
        .expect("cas");
    assert!(result.success());
    assert_eq!(result.current_value.as_deref(), Some(b"idle".as_slice()));
    let val = engine.get(0, 1, "state", b"p1", 1000);
    assert_eq!(val.as_deref(), Some(b"in_match".as_slice()));
}

#[test]
fn cas_failure() {
    let mut engine = make_engine();
    engine
        .put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "state",
            key: b"p1",
            value: b"fighting",
            ttl_ms: 0,
            now_ms: 1000,
            surrogate: row_surrogate(b"seeded"),
        })
        .expect("a bound row writes");
    let result = engine
        .cas(ctx("state", b"p1"), b"idle", b"in_match", &admit_any, None)
        .expect("cas");
    assert!(!result.success());
    assert_eq!(
        result.current_value.as_deref(),
        Some(b"fighting".as_slice())
    );
    // Value unchanged.
    let val = engine.get(0, 1, "state", b"p1", 1000);
    assert_eq!(val.as_deref(), Some(b"fighting".as_slice()));
}

#[test]
fn getset_new_key() {
    let mut engine = make_engine();
    let old = engine
        .getset(ctx("session", b"tok"), b"new-token", &admit_any, None)
        .expect("getset")
        .old;
    assert!(old.is_none());
    let val = engine.get(0, 1, "session", b"tok", 1000);
    assert_eq!(val.as_deref(), Some(b"new-token".as_slice()));
}

#[test]
fn getset_existing_key() {
    let mut engine = make_engine();
    engine
        .put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "session",
            key: b"tok",
            value: b"old-token",
            ttl_ms: 0,
            now_ms: 1000,
            surrogate: row_surrogate(b"seeded"),
        })
        .expect("a bound row writes");
    let old = engine
        .getset(ctx("session", b"tok"), b"new-token", &admit_any, None)
        .expect("getset")
        .old;
    assert_eq!(old.as_deref(), Some(b"old-token".as_slice()));
    let val = engine.get(0, 1, "session", b"tok", 1000);
    assert_eq!(val.as_deref(), Some(b"new-token".as_slice()));
}

#[test]
fn atomic_ops_propagate_kv_identity_conflict() {
    let mut engine = make_engine();
    engine.seed_conflicting_identity_for_test(0, 2, "colliding", 0, 1, "victim");
    let conflict_ctx = AtomicKeyCtx {
        database_id: 0,
        tenant_id: 2,
        collection: "colliding",
        key: b"k",
        now_ms: 1000,
        surrogate: row_surrogate(b"k"),
    };
    assert!(matches!(
        engine.incr(conflict_ctx, 1, 0, &RAW, &admit_any, None),
        Err(AtomicError::Identity(_))
    ));
    assert!(matches!(
        engine.incr_with_absolute_expiry(conflict_ctx, step(1, 5_000), 9_000, &admit_any, None,),
        Err(AtomicError::Identity(_))
    ));
    assert!(matches!(
        engine.incr_float(conflict_ctx, "1.5", &RAW, &admit_any, None),
        Err(AtomicError::Identity(_))
    ));
    assert!(matches!(
        engine.cas(conflict_ctx, b"", b"v", &admit_any, None),
        Err(AtomicError::Identity(_))
    ));
    assert!(matches!(
        engine.getset(conflict_ctx, b"v", &admit_any, None),
        Err(AtomicError::Identity(_))
    ));
}

#[test]
fn pk_column_excludes_declared_primary_key_across_kv_atomics() {
    use std::collections::HashMap;

    use nodedb_types::{Value, value_from_msgpack, value_to_msgpack};

    let encode_row = |fields: &[(&str, Value)]| -> Vec<u8> {
        let map: HashMap<String, Value> = fields
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect();
        value_to_msgpack(&Value::Object(map)).expect("encode row")
    };
    let decode_row = |bytes: &[u8]| -> HashMap<String, Value> {
        match value_from_msgpack(bytes).expect("decode row") {
            Value::Object(map) => map,
            other => panic!("expected typed row, got {other:?}"),
        }
    };

    let mut engine = make_engine();
    let initial = encode_row(&[
        ("acct_id", Value::Integer(1)),
        ("balance", Value::Integer(10)),
        ("acct_code", Value::String("pk-text".into())),
        ("status", Value::String("idle".into())),
    ]);
    engine
        .put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "accounts",
            key: b"a1",
            value: &initial,
            ttl_ms: 0,
            now_ms: 1000,
            surrogate: row_surrogate(b"a1"),
        })
        .expect("seed");

    let inc = engine
        .incr(
            ctx("accounts", b"a1"),
            5,
            0,
            &RAW,
            &admit_any,
            Some("acct_id"),
        )
        .expect("incr skips acct_id");
    assert_eq!(inc.value, 15);
    let cols = decode_row(&inc.written);
    assert_eq!(cols.get("acct_id"), Some(&Value::Integer(1)));
    assert_eq!(cols.get("balance"), Some(&Value::Integer(15)));

    let inc_abs = engine
        .incr_with_absolute_expiry(
            ctx("accounts", b"a1"),
            step(5, 0),
            9_000,
            &admit_any,
            Some("acct_id"),
        )
        .expect("incr_with_absolute_expiry skips acct_id");
    assert_eq!(inc_abs.value, 20);
    let cols = decode_row(&inc_abs.written);
    assert_eq!(cols.get("acct_id"), Some(&Value::Integer(1)));
    assert_eq!(cols.get("balance"), Some(&Value::Integer(20)));

    let inc_f = engine
        .incr_float(
            ctx("accounts", b"a1"),
            "2.5",
            &RAW,
            &admit_any,
            Some("acct_id"),
        )
        .expect("incr_float skips acct_id");
    assert!((inc_f.value - 22.5).abs() < f64::EPSILON);
    let cols = decode_row(&inc_f.written);
    assert_eq!(cols.get("acct_id"), Some(&Value::Integer(1)));
    assert_eq!(cols.get("balance"), Some(&Value::Float(22.5)));

    let cas_res = engine
        .cas(
            ctx("accounts", b"a1"),
            b"idle",
            b"active",
            &admit_any,
            Some("acct_code"),
        )
        .expect("cas skips acct_code");
    assert!(cas_res.success());
    let cols = decode_row(&cas_res.written.expect("cas wrote"));
    assert_eq!(
        cols.get("acct_code"),
        Some(&Value::String("pk-text".into()))
    );
    assert_eq!(cols.get("status"), Some(&Value::String("active".into())));

    let gs_res = engine
        .getset(
            ctx("accounts", b"a1"),
            b"closed",
            &admit_any,
            Some("acct_code"),
        )
        .expect("getset skips acct_code");
    let cols = decode_row(&gs_res.written);
    assert_eq!(
        cols.get("acct_code"),
        Some(&Value::String("pk-text".into()))
    );
    assert_eq!(cols.get("status"), Some(&Value::String("closed".into())));
}

#[test]
fn failed_or_mismatched_atomics_do_not_create_empty_table() {
    let mut engine = make_engine();
    let tkey = crate::engine::kv::engine_helpers::table_key(0, 1, "missing");

    let cas_res = engine
        .cas(ctx("missing", b"k1"), b"expected", b"new", &admit_any, None)
        .expect("cas miss");
    assert!(!cas_res.success());
    assert!(!engine.tables.contains_key(&tkey));

    let deny = |_: &[u8]| -> Result<Option<Vec<u8>>, AtomicError> {
        Err(AtomicError::Rejected(Box::new(
            crate::Error::RejectedAuthz {
                tenant_id: crate::types::TenantId::new(1),
                resource: "test".into(),
            },
        )))
    };
    assert!(
        engine
            .incr(ctx("missing", b"k1"), 1, 0, &RAW, &deny, None)
            .is_err()
    );
    assert!(!engine.tables.contains_key(&tkey));

    assert!(
        engine
            .incr_float(ctx("missing", b"k1"), "not-a-float", &RAW, &admit_any, None)
            .is_err()
    );
    assert!(!engine.tables.contains_key(&tkey));

    assert!(
        engine
            .getset(ctx("missing", b"k1"), b"v", &deny, None)
            .is_err()
    );
    assert!(!engine.tables.contains_key(&tkey));
}
