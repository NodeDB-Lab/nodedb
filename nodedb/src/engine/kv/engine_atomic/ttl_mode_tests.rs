// SPDX-License-Identifier: BUSL-1.1

//! The TTL an `INCR` arms under each `KvTtlMode`.

use nodedb_physical::physical_plan::{KvCounterShape, KvTtlMode};

use super::super::engine::KvEngine;
use super::super::engine_write::KvPutParams;
use super::types::*;
use crate::engine::kv::test_support::row_surrogate;

static RAW: KvCounterShape = KvCounterShape::Raw;

/// A raw-shaped `INCR` step under `ttl_mode`.
fn step(delta: i64, ttl_ms: u64, ttl_mode: KvTtlMode) -> IncrStep<'static> {
    IncrStep {
        delta,
        ttl_ms,
        ttl_mode,
        shape: &RAW,
    }
}

fn make_engine() -> KvEngine {
    KvEngine::new(1000, 16, 0.75, 4, 64, 1000, 1024)
}

/// Build a key context for tests (database 0, tenant 1) at `now_ms`.
fn ctx_at<'a>(collection: &'a str, key: &'a [u8], now_ms: u64) -> AtomicKeyCtx<'a> {
    AtomicKeyCtx {
        database_id: 0,
        tenant_id: 1,
        collection,
        key,
        now_ms,
        surrogate: row_surrogate(key),
    }
}

/// Run one `INCR` on `counters/key` at `now_ms`.
fn incr_at(engine: &mut KvEngine, key: &[u8], now_ms: u64, step: IncrStep<'_>) -> i64 {
    engine
        .incr_step(ctx_at("counters", key, now_ms), step, &admit_any, None)
        .expect("incr")
        .value
}

fn ttl_at(engine: &KvEngine, key: &[u8], now_ms: u64) -> Option<i64> {
    engine.get_ttl_ms(0, 1, "counters", key, now_ms)
}

/// Seed `counters/key` with `value` and an expiry of `1000 + ttl_ms`.
fn seed(engine: &mut KvEngine, key: &[u8], value: &[u8], ttl_ms: u64) {
    engine
        .put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "counters",
            key,
            value,
            ttl_ms,
            now_ms: 1000,
            surrogate: row_surrogate(key),
        })
        .expect("a bound row writes");
}

#[test]
fn on_create_arms_the_ttl_on_an_absent_key() {
    let mut engine = make_engine();
    let value = incr_at(&mut engine, b"w", 1000, step(1, 5_000, KvTtlMode::OnCreate));
    assert_eq!(value, 1);
    assert_eq!(ttl_at(&engine, b"w", 1000), Some(5_000));
}

#[test]
fn on_create_keeps_the_ttl_of_a_live_key() {
    let mut engine = make_engine();
    incr_at(&mut engine, b"w", 1000, step(1, 5_000, KvTtlMode::OnCreate));
    let value = incr_at(&mut engine, b"w", 3000, step(1, 5_000, KvTtlMode::OnCreate));
    assert_eq!(value, 2);
    assert_eq!(
        ttl_at(&engine, b"w", 3000),
        Some(3_000),
        "a later write in the window keeps the expiry the first write armed"
    );
}

#[test]
fn on_create_never_arms_a_ttl_on_a_live_key_with_none() {
    let mut engine = make_engine();
    seed(&mut engine, b"w", b"4", 0);
    incr_at(&mut engine, b"w", 2000, step(1, 5_000, KvTtlMode::OnCreate));
    assert_eq!(ttl_at(&engine, b"w", 2000), Some(-1));
}

#[test]
fn on_create_rearms_an_expired_unreaped_key() {
    let mut engine = make_engine();
    incr_at(&mut engine, b"w", 1000, step(7, 5_000, KvTtlMode::OnCreate));
    // Expired at 6000. Nothing reaps it, so the entry is still stored.
    let value = incr_at(&mut engine, b"w", 7000, step(1, 5_000, KvTtlMode::OnCreate));
    assert_eq!(value, 1, "an expired key counts from zero");
    assert_eq!(ttl_at(&engine, b"w", 7000), Some(5_000));
}

#[test]
fn on_create_with_a_recorded_instant_installs_it_only_on_a_new_key() {
    let mut engine = make_engine();
    engine
        .incr_with_absolute_expiry(
            ctx_at("counters", b"w", 1000),
            step(1, 5_000, KvTtlMode::OnCreate),
            6_000,
            &admit_any,
            None,
        )
        .expect("incr");
    engine
        .incr_with_absolute_expiry(
            ctx_at("counters", b"w", 3000),
            step(1, 5_000, KvTtlMode::OnCreate),
            8_000,
            &admit_any,
            None,
        )
        .expect("incr");
    assert_eq!(ttl_at(&engine, b"w", 3000), Some(3_000));
}

#[test]
fn reset_rearms_the_ttl_of_a_live_key() {
    let mut engine = make_engine();
    incr_at(&mut engine, b"w", 1000, step(1, 5_000, KvTtlMode::Reset));
    incr_at(&mut engine, b"w", 3000, step(1, 5_000, KvTtlMode::Reset));
    assert_eq!(ttl_at(&engine, b"w", 3000), Some(5_000));
}

#[test]
fn reset_with_no_ttl_preserves_the_stored_expiry() {
    let mut engine = make_engine();
    seed(&mut engine, b"w", b"4", 5_000);
    incr_at(&mut engine, b"w", 2000, step(1, 0, KvTtlMode::Reset));
    assert_eq!(ttl_at(&engine, b"w", 2000), Some(4_000));
}

#[test]
fn preserve_keeps_the_stored_expiry_and_ignores_ttl_ms() {
    let mut engine = make_engine();
    seed(&mut engine, b"w", b"4", 5_000);
    incr_at(&mut engine, b"w", 2000, step(1, 9_000, KvTtlMode::Preserve));
    assert_eq!(ttl_at(&engine, b"w", 2000), Some(4_000));
}

#[test]
fn preserve_gives_a_new_key_no_ttl() {
    let mut engine = make_engine();
    incr_at(&mut engine, b"w", 1000, step(1, 9_000, KvTtlMode::Preserve));
    assert_eq!(ttl_at(&engine, b"w", 1000), Some(-1));
}
