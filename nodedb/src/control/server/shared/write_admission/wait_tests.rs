use std::time::Duration;

use super::*;

fn coll() -> LockKey {
    LockKey::Collection {
        collection: Arc::from("c"),
    }
}

fn waiter(lock_manager: &Arc<Mutex<LockManager>>) -> AdmissionWait {
    AdmissionWait::new(
        Arc::clone(lock_manager),
        TxnId::new(TxnId::AUTOCOMMIT_EPOCH, 1),
        BTreeMap::from([(coll(), LockMode::Exclusive)]),
        None,
    )
}

/// The waiter takes its keys once the Calvin holder releases them.
#[tokio::test]
async fn a_waiter_takes_its_keys_after_the_holder_releases() {
    let lock_manager = Arc::new(Mutex::new(LockManager::new()));
    let holder = TxnId::new(7, 0);
    assert!(
        lock_manager
            .lock()
            .expect("lock table")
            .try_acquire(holder, BTreeMap::from([(coll(), LockMode::Intent)]))
    );
    let wait = tokio::spawn(
        waiter(&lock_manager).acquire(tokio::time::Instant::now() + Duration::from_secs(10)),
    );
    tokio::task::yield_now().await;
    assert!(
        !wait.is_finished(),
        "the waiter waits while the key is held"
    );
    lock_manager.lock().expect("lock table").release(holder);
    let guard = wait.await.expect("join").expect("the keys free up");
    drop(guard);
    assert_eq!(lock_manager.lock().expect("lock table").lock_count(), 0);
}

/// The waiter gives up at its deadline and holds nothing.
#[tokio::test]
async fn a_waiter_gives_up_at_its_deadline() {
    let lock_manager = Arc::new(Mutex::new(LockManager::new()));
    let holder = TxnId::new(7, 0);
    assert!(
        lock_manager
            .lock()
            .expect("lock table")
            .try_acquire(holder, BTreeMap::from([(coll(), LockMode::Exclusive)]))
    );
    let outcome = waiter(&lock_manager)
        .acquire(tokio::time::Instant::now() + Duration::from_millis(20))
        .await;
    assert!(matches!(
        outcome,
        Err(crate::Error::DeadlineExceeded { .. })
    ));
    assert_eq!(lock_manager.lock().expect("lock table").holder_count(), 1);
    assert_eq!(
        lock_manager.lock().expect("lock table").watcher_count(),
        0,
        "a waiter past its deadline leaves no watch"
    );
}

fn row(surrogate: u32) -> LockKey {
    LockKey::Surrogate {
        collection: Arc::from("other"),
        surrogate,
    }
}

/// Releases of keys the waiter does not wait on never wake it to probe.
#[tokio::test]
async fn a_waiter_sleeps_through_releases_of_other_keys() {
    let lock_manager = Arc::new(Mutex::new(LockManager::new()));
    let holder = TxnId::new(7, 0);
    assert!(
        lock_manager
            .lock()
            .expect("lock table")
            .try_acquire(holder, BTreeMap::from([(coll(), LockMode::Exclusive)]))
    );
    let wait = tokio::spawn(
        waiter(&lock_manager).acquire(tokio::time::Instant::now() + Duration::from_secs(10)),
    );
    tokio::task::yield_now().await;
    assert_eq!(lock_manager.lock().expect("lock table").watcher_count(), 1);

    for n in 0..100 {
        let other = TxnId::new(8, n);
        let mut table = lock_manager.lock().expect("lock table");
        assert!(table.try_acquire(other, BTreeMap::from([(row(n), LockMode::Exclusive)])));
        table.release(other);
    }
    tokio::task::yield_now().await;
    assert!(
        !wait.is_finished(),
        "the waiter waits while its key is held"
    );
    assert_eq!(
        lock_manager
            .lock()
            .expect("lock table")
            .watch_registrations(),
        1,
        "the waiter probed once"
    );

    lock_manager.lock().expect("lock table").release(holder);
    let guard = wait.await.expect("join").expect("the keys free up");
    assert_eq!(
        lock_manager
            .lock()
            .expect("lock table")
            .watch_registrations(),
        1
    );
    drop(guard);
    assert_eq!(lock_manager.lock().expect("lock table").lock_count(), 0);
}

/// A waiter dropped mid-wait unfiles its watch.
#[tokio::test]
async fn a_cancelled_waiter_drops_its_watch() {
    let lock_manager = Arc::new(Mutex::new(LockManager::new()));
    let holder = TxnId::new(7, 0);
    assert!(
        lock_manager
            .lock()
            .expect("lock table")
            .try_acquire(holder, BTreeMap::from([(coll(), LockMode::Exclusive)]))
    );
    let mut acquire = Box::pin(
        waiter(&lock_manager).acquire(tokio::time::Instant::now() + Duration::from_secs(10)),
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(20), acquire.as_mut())
            .await
            .is_err(),
        "the waiter waits while its key is held"
    );
    assert_eq!(lock_manager.lock().expect("lock table").watcher_count(), 1);
    drop(acquire);
    assert_eq!(
        lock_manager.lock().expect("lock table").watcher_count(),
        0,
        "a cancelled waiter leaves no watch"
    );
    assert_eq!(lock_manager.lock().expect("lock table").holder_count(), 1);
}
