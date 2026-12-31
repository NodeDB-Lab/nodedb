// SPDX-License-Identifier: BUSL-1.1

//! Regression tests for Calvin cross-shard reservation/commit lock ordering (#781).

use std::sync::Arc;

use super::*;
use crate::control::cluster::calvin::scheduler::lock::lock_entry::AcquireOutcome;

fn key(name: &str) -> LockKey {
    LockKey::Surrogate {
        collection: Arc::from(name),
        surrogate: 1,
    }
}

fn exclusive(names: &[&str]) -> BTreeMap<LockKey, LockMode> {
    names
        .iter()
        .map(|n| (key(n), LockMode::Exclusive))
        .collect()
}

fn txn(epoch: u64, pos: u32) -> TxnId {
    TxnId::new(epoch, pos)
}

fn reservation(epoch: u64, n: u32) -> TxnId {
    TxnId::new(epoch, TxnId::RESERVATION_POSITION_BAND + n)
}

/// Regression (#781 Test #1): two reservations minted in opposite order to
/// their commit epochs (`R_40` commits as `epoch=46`, `R_42` commits as
/// `epoch=45`) hand off cleanly to committed `TxnId`s and never invert across
/// vShards.
#[test]
fn promoted_reservations_follow_commit_epoch_order_across_vshards() {
    let (mut shard_111, mut shard_256) = (LockManager::new(), LockManager::new());
    let (r_40, r_42) = (reservation(40, 0), reservation(42, 0));
    let (t_45, t_46) = (txn(45, 0), txn(46, 0));

    assert_eq!(
        shard_111.acquire_shared(r_40, key("p")).outcome,
        AcquireOutcome::Ready
    );
    assert_eq!(
        shard_111.acquire_shared(r_42, key("p")).outcome,
        AcquireOutcome::Ready
    );
    assert_eq!(
        shard_256.acquire_shared(r_42, key("o")).outcome,
        AcquireOutcome::Ready
    );
    assert_eq!(
        shard_256.acquire_shared(r_40, key("o")).outcome,
        AcquireOutcome::Ready
    );

    // Epoch 45 (with younger reservation R_42) commits first on BOTH shards
    // and wounds uncommitted R_40 immediately.
    assert_eq!(
        shard_111
            .promote_reservation_and_acquire(t_45, Some(r_42), exclusive(&["p"]))
            .outcome,
        AcquireOutcome::Ready
    );
    assert_eq!(
        shard_256
            .promote_reservation_and_acquire(t_45, Some(r_42), exclusive(&["o"]))
            .outcome,
        AcquireOutcome::Ready
    );

    // Epoch 46 (with older reservation R_40) blocks cleanly behind committed t_45.
    assert_eq!(
        shard_111
            .promote_reservation_and_acquire(t_46, Some(r_40), exclusive(&["p"]))
            .outcome,
        AcquireOutcome::Blocked
    );
    assert_eq!(
        shard_256
            .promote_reservation_and_acquire(t_46, Some(r_40), exclusive(&["o"]))
            .outcome,
        AcquireOutcome::Blocked
    );
    assert_eq!(shard_111.release(t_45), vec![t_46]);
    assert_eq!(shard_256.release(t_45), vec![t_46]);
    shard_111.assert_consistent();
    shard_256.assert_consistent();
}

/// Regression (#781): when committed `T_44` and uncommitted reservation `R_40`
/// both hold `Shared(K)` and committed `T_45` waits for `Exclusive(K)`,
/// releasing `T_44` evicts `R_40` and promotes `T_45` immediately.
#[test]
fn promote_waiters_evicts_uncommitted_reservation_for_committed_waiter() {
    let mut lm = LockManager::new();
    let (r_40, t_44, t_45) = (reservation(40, 0), txn(44, 0), txn(45, 0));

    assert_eq!(
        lm.acquire_shared(r_40, key("k")).outcome,
        AcquireOutcome::Ready
    );
    assert_eq!(
        lm.acquire_shared(t_44, key("k")).outcome,
        AcquireOutcome::Ready
    );
    assert_eq!(
        lm.acquire(t_45, exclusive(&["k"])).outcome,
        AcquireOutcome::Blocked
    );

    assert_eq!(lm.release(t_44), vec![t_45]);
    let entry = lm.table.get(&key("k")).unwrap();
    assert_eq!(entry.mode, LockMode::Exclusive);
    assert_eq!(entry.holder_ids(), vec![t_45]);
    assert!(entry.waiters.is_empty());
    lm.assert_consistent();
}

/// Regression (#781): a committed transaction holding `Shared(K)` after
/// reservation promotion is never wounded by a later committed transaction.
#[test]
fn promoted_committed_shared_holder_is_never_wounded() {
    let mut lm = LockManager::new();
    let (r_40, r_42) = (reservation(40, 0), reservation(42, 0));
    let (t_45, t_46) = (txn(45, 0), txn(46, 0));
    let shared_k = BTreeMap::from([(key("k"), LockMode::Shared)]);

    assert_eq!(
        lm.acquire_shared(r_42, key("k")).outcome,
        AcquireOutcome::Ready
    );
    assert_eq!(
        lm.promote_reservation_and_acquire(t_45, Some(r_42), shared_k)
            .outcome,
        AcquireOutcome::Ready
    );
    assert_eq!(
        lm.promote_reservation_and_acquire(t_46, Some(r_40), exclusive(&["k"]))
            .outcome,
        AcquireOutcome::Blocked
    );
    let entry = lm.table.get(&key("k")).unwrap();
    assert_eq!(entry.holder_ids(), vec![t_45]);
    assert!(entry.has_waiter(t_46));
    lm.assert_consistent();
}

/// Regression (#781): when committed `T_45` requests `{K1: Exclusive,
/// K2: Exclusive}` while committed `T_10` holds `Exclusive(K1)` and
/// uncommitted `Shared` reservation `R_40` holds `K2`, `T_45` wounds `R_40`
/// on `K2`, waits only on `K1`, and promotes to `Ready` as soon as `T_10`
/// releases `K1`.
#[test]
fn multi_key_blocked_committed_txn_wounds_uncommitted_reservation() {
    let mut lm = LockManager::new();
    let (t_10, r_40, t_45) = (txn(10, 0), reservation(40, 0), txn(45, 0));

    assert_eq!(
        lm.acquire(t_10, exclusive(&["k1"])).outcome,
        AcquireOutcome::Ready
    );
    assert_eq!(
        lm.acquire_shared(r_40, key("k2")).outcome,
        AcquireOutcome::Ready
    );

    assert_eq!(
        lm.acquire(t_45, exclusive(&["k1", "k2"])).outcome,
        AcquireOutcome::Blocked
    );
    let k1 = lm.table.get(&key("k1")).unwrap();
    assert!(k1.has_waiter(t_45));
    let k2 = lm.table.get(&key("k2")).unwrap();
    assert_eq!(k2.mode, LockMode::Exclusive);
    assert_eq!(k2.holder_ids(), vec![t_45]);
    assert!(k2.waiters.is_empty());
    lm.assert_consistent();

    assert_eq!(lm.release(t_10), vec![t_45]);
    assert!(lm.is_ready(t_45, &exclusive(&["k1", "k2"])));
    lm.assert_consistent();
}
