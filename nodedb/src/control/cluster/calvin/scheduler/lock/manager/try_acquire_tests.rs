use std::time::Duration;

use super::*;

fn coll() -> LockKey {
    LockKey::Collection {
        collection: Arc::from("c"),
    }
}

fn row(surrogate: u32) -> LockKey {
    LockKey::Surrogate {
        collection: Arc::from("other"),
        surrogate,
    }
}

#[test]
fn try_acquire_joins_compatible_holders_and_refuses_conflicts() {
    let mut lm = LockManager::new();
    let (a, b, c) = (TxnId::new(1, 0), TxnId::new(1, 1), TxnId::new(1, 2));
    assert!(lm.try_acquire(a, BTreeMap::from([(coll(), LockMode::Intent)])));
    assert!(lm.try_acquire(b, BTreeMap::from([(coll(), LockMode::Intent)])));
    assert!(!lm.try_acquire(c, BTreeMap::from([(coll(), LockMode::Exclusive)])));
    let entry = lm.table.get(&coll()).unwrap();
    assert_eq!(entry.holder_ids(), vec![a, b]);
    assert!(entry.waiters.is_empty(), "a refused probe leaves no waiter");
}

/// Releases of other keys leave a watch asleep and filed. The release of
/// its blocking key wakes it once and unfiles it.
#[tokio::test]
async fn a_watch_wakes_only_on_a_release_of_its_blocking_key() {
    let mut lm = LockManager::new();
    let holder = TxnId::new(1, 0);
    let watcher = TxnId::new(TxnId::AUTOCOMMIT_EPOCH, 0);
    let request = BTreeMap::from([(coll(), LockMode::Intent)]);
    let signal = Arc::new(Notify::new());
    assert!(lm.try_acquire(holder, BTreeMap::from([(coll(), LockMode::Exclusive)])));
    assert_eq!(
        lm.try_acquire_or_watch(watcher, &request, &signal),
        GateProbe::Blocked(coll())
    );
    assert_eq!(lm.watcher_count(), 1);

    for n in 0..100 {
        let other = TxnId::new(2, n);
        assert!(lm.try_acquire(other, BTreeMap::from([(row(n), LockMode::Exclusive)])));
        lm.release(other);
    }
    assert_eq!(lm.watcher_count(), 1, "other keys leave the watch filed");
    assert!(
        tokio::time::timeout(Duration::from_millis(10), signal.notified())
            .await
            .is_err(),
        "other keys never wake the watch"
    );

    lm.release(holder);
    assert_eq!(lm.watcher_count(), 0, "the release unfiles the watch");
    tokio::time::timeout(Duration::from_secs(5), signal.notified())
        .await
        .expect("the stored permit wakes the watch");
    assert_eq!(
        lm.try_acquire_or_watch(watcher, &request, &signal),
        GateProbe::Acquired
    );
    assert_eq!(lm.watch_registrations(), 1);
    assert!(lm.release(watcher).is_empty());
    assert_eq!(lm.lock_count(), 0);
}
