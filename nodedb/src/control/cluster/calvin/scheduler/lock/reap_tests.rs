use std::collections::BTreeMap;
use std::sync::Arc;

use super::*;
use crate::control::cluster::calvin::scheduler::lock::lock_entry::AcquireOutcome;
use crate::control::cluster::calvin::scheduler::lock::lock_key::LockKey;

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

fn resv(epoch: u64, pos_offset: u32) -> TxnId {
    TxnId::new(epoch, TxnId::RESERVATION_POSITION_BAND + pos_offset)
}

#[test]
fn reap_releases_expired_shared_reservation() {
    let mut lm = LockManager::new();
    let r = resv(1, 0);
    assert_eq!(
        lm.acquire_shared(r, key("k")).outcome,
        AcquireOutcome::Ready
    );
    assert_eq!(lm.lock_count(), 1);

    let promoted = lm.reap_expired_shared(100);
    assert!(promoted.is_empty(), "no waiter queued behind the key");
    assert_eq!(lm.lock_count(), 0, "the reservation's key is freed");
    assert_eq!(lm.holder_count(), 0, "the reservation is released");
}

#[test]
fn reap_ignores_within_lease() {
    let mut lm = LockManager::new();
    let r = resv(90, 0);
    assert_eq!(
        lm.acquire_shared(r, key("k")).outcome,
        AcquireOutcome::Ready
    );

    let promoted = lm.reap_expired_shared(50);
    assert!(promoted.is_empty());
    assert_eq!(lm.lock_count(), 1, "still within the lease, not reaped");
    assert!(lm.table.get(&key("k")).unwrap().holds(r));
}

#[test]
fn reap_ignores_non_reservation_owner() {
    let mut lm = LockManager::new();
    let t = txn(1, 0);
    assert_eq!(lm.acquire(t, keyset(&["k"])).outcome, AcquireOutcome::Ready);

    let promoted = lm.reap_expired_shared(100);
    assert!(promoted.is_empty());
    assert_eq!(
        lm.lock_count(),
        1,
        "a real txn's exclusive lock is never reaped"
    );
    assert!(lm.table.get(&key("k")).unwrap().holds(t));
}

#[test]
fn reap_skips_self_upgraded_reservation() {
    let mut lm = LockManager::new();
    let r = resv(1, 0);
    assert_eq!(
        lm.acquire_shared(r, key("k")).outcome,
        AcquireOutcome::Ready
    );
    // Self-upgrade to exclusive: a commit in flight under this reservation.
    assert_eq!(lm.acquire(r, keyset(&["k"])).outcome, AcquireOutcome::Ready);

    let promoted = lm.reap_expired_shared(100);
    assert!(promoted.is_empty());
    let entry = lm.table.get(&key("k")).unwrap();
    assert_eq!(
        entry.mode,
        LockMode::Exclusive,
        "mid-commit reservation is left alone"
    );
    assert_eq!(entry.holders.len(), 1);
    assert_eq!(entry.holder_ids()[0], r);
}

#[test]
fn reap_promotes_waiter() {
    let mut lm = LockManager::new();
    let r = resv(1, 0);
    // Younger reservation within the lease window (`>= 100`): waits behind `r`
    // under reservation-vs-reservation wound-wait and survives the reap.
    let waiter = resv(150, 0);

    assert_eq!(
        lm.acquire_shared(r, key("k")).outcome,
        AcquireOutcome::Ready
    );
    assert_eq!(
        lm.acquire(waiter, keyset(&["k"])).outcome,
        AcquireOutcome::Blocked
    );
    assert!(
        lm.table
            .get(&key("k"))
            .unwrap()
            .waiters
            .iter()
            .any(|(w, _)| *w == waiter)
    );

    let promoted = lm.reap_expired_shared(100);
    assert_eq!(
        promoted,
        vec![waiter],
        "reaping the stuck reservation unblocks the younger waiter"
    );

    let entry = lm.table.get(&key("k")).unwrap();
    assert_eq!(entry.mode, LockMode::Exclusive);
    assert_eq!(entry.holders.len(), 1);
    assert_eq!(entry.holder_ids()[0], waiter);
}

#[test]
fn reap_releases_a_waiting_reservation() {
    let mut lm = LockManager::new();
    let writer = txn(1, 0);
    let r = resv(1, 0);
    let later = txn(2, 0);

    assert_eq!(
        lm.acquire(writer, keyset(&["k"])).outcome,
        AcquireOutcome::Ready
    );
    assert_eq!(
        lm.acquire_shared(r, key("k")).outcome,
        AcquireOutcome::Blocked
    );
    assert_eq!(
        lm.acquire(later, keyset(&["k"])).outcome,
        AcquireOutcome::Blocked
    );

    assert!(lm.reap_expired_shared(100).is_empty());
    // The reaped reservation no longer queues ahead of `later`.
    assert_eq!(lm.release(writer), vec![later]);
}
