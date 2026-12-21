use std::sync::Arc;

use super::*;

fn key(name: &str) -> LockKey {
    LockKey::Surrogate {
        collection: Arc::from(name),
        surrogate: 1,
    }
}

fn keyset(names: &[&str]) -> BTreeMap<LockKey, LockMode> {
    names
        .iter()
        .map(|n| (key(n), LockMode::Exclusive))
        .collect()
}

fn txn(epoch: u64, pos: u32) -> TxnId {
    TxnId::new(epoch, pos)
}

/// A refused request names each key that blocks it, with the holders
/// and the waiters ahead. A free key names nothing.
#[test]
fn contention_names_the_keys_that_block_a_request() {
    let mut lm = LockManager::new();
    let (holder, waiter, probe) = (txn(1, 0), txn(1, 1), txn(1, 2));
    lm.acquire(holder, keyset(&["x"]));
    lm.acquire(waiter, keyset(&["x"]));
    let request = keyset(&["x", "free"]);
    assert!(!lm.try_acquire(probe, request.clone()));
    assert_eq!(
        lm.contention(probe, &request),
        vec![KeyContention {
            key: key("x"),
            requested: LockMode::Exclusive,
            held: LockMode::Exclusive,
            holders: vec![holder],
            waiters: vec![(waiter, LockMode::Exclusive)],
        }]
    );
}

#[test]
fn is_ready_returns_true_when_all_keys_free_or_self_at_front() {
    let mut lm = LockManager::new();
    let t1 = txn(1, 0);
    let t2 = txn(1, 1);
    lm.acquire(t1, keyset(&["x", "y"]));
    lm.acquire(t2, keyset(&["x", "y"]));

    // t2 is not ready while t1 holds.
    assert!(!lm.is_ready(t2, &keyset(&["x", "y"])));

    // Release t1 — t2 becomes holder on both keys.
    lm.release(t1);
    // After release, t2 is promoted to holder on both keys.
    assert!(lm.is_ready(t2, &keyset(&["x", "y"])));
}
