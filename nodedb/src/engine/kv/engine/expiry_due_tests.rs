use crate::engine::kv::test_support::row_surrogate;
use crate::engine::kv::{KvEngine, KvPutParams};

fn engine() -> KvEngine {
    KvEngine::new(0, 16, 0.75, 4, 64, 1000, 1024)
}

/// Whether `s` holds a value, judged before any expiry.
fn stored(e: &KvEngine) -> bool {
    e.get(0, 1, "c", b"s", 0).is_some()
}

fn put(e: &mut KvEngine, key: &[u8], ttl_ms: u64) {
    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "c",
        key,
        value: b"v",
        ttl_ms,
        now_ms: 1_000,
        surrogate: row_surrogate(key),
    })
    .expect("a bound row writes");
}

/// The tick reaps nothing. It only hands the entry to the due set, and
/// the key stays stored until a replicated reap applies.
#[test]
fn the_tick_reaps_nothing_and_holds_the_entry_due() {
    let mut e = engine();
    put(&mut e, b"s", 500);
    assert_eq!(e.collect_due_expiries(10_000), 1);
    assert!(
        e.due_expiries(16, &[0]).is_empty(),
        "a mirror's expiry arrives through the log"
    );
    assert_eq!(e.due_len(), 1, "the skipped entry stays due");
    let due = e.due_expiries(16, &[]);
    assert_eq!(due.len(), 1);
    assert_eq!(
        (due[0].key.as_slice(), due[0].expire_at_ms),
        (&b"s"[..], 1_500)
    );
    assert!(stored(&e), "the key stays until a reap applies");

    assert!(e.reap_due(0, 1, "c", b"s", 1_500).is_some());
    assert_eq!(e.due_len(), 0);
    assert!(!stored(&e));
}

/// A reap of an expiry the key no longer holds drops the stale entry
/// and keeps the key.
#[test]
fn a_stale_reap_drops_the_entry_and_keeps_the_key() {
    let mut e = engine();
    put(&mut e, b"s", 500);
    e.collect_due_expiries(10_000);
    // A write gives the key a new TTL after the entry fell due.
    put(&mut e, b"s", 1_000_000);
    assert!(e.reap_due(0, 1, "c", b"s", 1_500).is_none());
    assert_eq!(e.due_len(), 0);
    assert!(stored(&e));
}

/// Two replicas that hand the entry out at different times reap the
/// same version at the same ordinal when the reap applies.
#[test]
fn replicas_that_tick_apart_converge_on_the_reap() {
    let mut ahead = engine();
    let mut behind = engine();
    put(&mut ahead, b"s", 500);
    put(&mut behind, b"s", 500);
    ahead.collect_due_expiries(10_000);
    // `behind` has not ticked: its wheel still holds the entry.
    assert!(ahead.reap_due(0, 1, "c", b"s", 1_500).is_some());
    assert!(behind.reap_due(0, 1, "c", b"s", 1_500).is_some());
    assert_eq!(
        behind.collect_due_expiries(10_000),
        0,
        "the wheel entry is gone"
    );
    assert_eq!(ahead.due_len(), behind.due_len());
}
