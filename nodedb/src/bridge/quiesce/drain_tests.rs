use super::*;

const DB: u64 = 0;

#[tokio::test]
async fn drain_resolves_immediately_when_no_open_scans() {
    let q = CollectionQuiesce::new();
    let _hold = q.begin_drain(DB, 1, "c");
    q.wait_until_drained(DB, 1, "c").await;
}

#[tokio::test]
async fn drain_waits_for_last_scan_to_release() {
    let q = CollectionQuiesce::new();
    let g1 = q.try_start_scan(DB, 1, "c").unwrap();
    let g2 = q.try_start_scan(DB, 1, "c").unwrap();
    let _hold = q.begin_drain(DB, 1, "c");

    let q_clone = Arc::clone(&q);
    let drain_task = tokio::spawn(async move {
        q_clone.wait_until_drained(DB, 1, "c").await;
    });

    // Briefly yield so the drain task parks.
    tokio::task::yield_now().await;
    assert!(
        !drain_task.is_finished(),
        "drain must not resolve while scans open"
    );

    drop(g1);
    tokio::task::yield_now().await;
    assert!(
        !drain_task.is_finished(),
        "drain must not resolve with 1 scan still open"
    );

    drop(g2);
    drain_task.await.unwrap();
}

#[tokio::test]
async fn a_released_hold_clears_the_drain() {
    let q = CollectionQuiesce::new();
    let hold = q.begin_drain(DB, 1, "c");
    assert!(q.is_draining(DB, 1, "c"));

    hold.release();
    assert!(!q.is_draining(DB, 1, "c"));
}

#[tokio::test]
async fn is_draining_until_every_holder_releases() {
    let q = CollectionQuiesce::new();
    let first = q.begin_drain(DB, 1, "c");
    let second = q.begin_drain(DB, 1, "c");

    // One holder released — still draining while the other holds.
    drop(first);
    assert!(q.is_draining(DB, 1, "c"));

    // Last holder released — drain clears.
    drop(second);
    assert!(!q.is_draining(DB, 1, "c"));
    assert!(q.try_start_scan(DB, 1, "c").is_ok());
}

/// A parked waiter can hold the last reference to the registry. Its drop must
/// end the notification before the registry that owns it. Miri reports the
/// reverse order.
#[test]
fn a_parked_waiter_drops_with_the_last_registry_reference() {
    let q = CollectionQuiesce::new();
    let scan = q.try_start_scan(DB, 1, "c").unwrap();
    let mut waiter = Box::pin(q.wait_until_drained(DB, 1, "c"));
    let mut cx = Context::from_waker(std::task::Waker::noop());
    assert!(waiter.as_mut().poll(&mut cx).is_pending());
    drop(scan);
    let registry = Arc::downgrade(&q);
    drop(q);
    assert_eq!(registry.strong_count(), 1, "the waiter holds the last one");
    drop(waiter);
    assert_eq!(registry.strong_count(), 0);
}
