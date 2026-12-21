use super::*;
use std::sync::atomic::{AtomicI64, Ordering};

#[test]
fn reserve_commit() {
    let mgr = GapFreeManager::new();
    let counter = AtomicI64::new(0);

    let handle = mgr
        .reserve(4, 1, "test", || {
            Ok(counter.fetch_add(1, Ordering::Relaxed) + 1)
        })
        .unwrap();

    assert_eq!(handle.value, 1);
    mgr.commit(&handle);
    assert_eq!(counter.load(Ordering::Relaxed), 1);
}

#[test]
fn reserve_rollback() {
    let mgr = GapFreeManager::new();
    let counter = AtomicI64::new(0);

    let handle = mgr
        .reserve(4, 1, "test", || {
            Ok(counter.fetch_add(1, Ordering::Relaxed) + 1)
        })
        .unwrap();

    assert_eq!(handle.value, 1);
    assert_eq!(counter.load(Ordering::Relaxed), 1);

    mgr.rollback(&handle, || {
        counter.fetch_sub(1, Ordering::Relaxed);
    });
    assert_eq!(counter.load(Ordering::Relaxed), 0);
}

#[test]
fn sequential_reservations() {
    let mgr = GapFreeManager::new();
    let counter = AtomicI64::new(0);

    let h1 = mgr
        .reserve(4, 1, "test", || {
            Ok(counter.fetch_add(1, Ordering::Relaxed) + 1)
        })
        .unwrap();
    mgr.commit(&h1);

    let h2 = mgr
        .reserve(4, 1, "test", || {
            Ok(counter.fetch_add(1, Ordering::Relaxed) + 1)
        })
        .unwrap();
    assert_eq!(h2.value, 2);
    mgr.commit(&h2);
}

#[test]
fn different_sequences_independent() {
    let mgr = GapFreeManager::new();
    let c1 = AtomicI64::new(0);
    let c2 = AtomicI64::new(0);

    let h1 = mgr
        .reserve(4, 1, "seq_a", || Ok(c1.fetch_add(1, Ordering::Relaxed) + 1))
        .unwrap();

    let h2 = mgr
        .reserve(4, 1, "seq_b", || Ok(c2.fetch_add(1, Ordering::Relaxed) + 1))
        .unwrap();

    assert_eq!(h1.value, 1);
    assert_eq!(h2.value, 1);
    mgr.commit(&h1);
    mgr.commit(&h2);
}

#[test]
fn concurrent_serialization() {
    // Verify that reserve() on the same sequence blocks until commit/rollback.
    let mgr = Arc::new(GapFreeManager::new());
    let counter = Arc::new(AtomicI64::new(0));
    let order = Arc::new(AtomicI64::new(0));

    let mgr2 = Arc::clone(&mgr);
    let counter2 = Arc::clone(&counter);
    let order2 = Arc::clone(&order);

    // First reservation — held for a bit.
    let h1 = mgr
        .reserve(4, 1, "test", || {
            Ok(counter.fetch_add(1, Ordering::SeqCst) + 1)
        })
        .unwrap();
    assert_eq!(h1.value, 1);
    order.store(1, Ordering::SeqCst);

    // Second reservation in another thread — should block.
    let t = std::thread::spawn(move || {
        let h2 = mgr2
            .reserve(4, 1, "test", || {
                Ok(counter2.fetch_add(1, Ordering::SeqCst) + 1)
            })
            .unwrap();
        // When we get here, h1 must have been committed (order == 2).
        assert!(order2.load(Ordering::SeqCst) >= 2);
        assert_eq!(h2.value, 2);
        mgr2.commit(&h2);
    });

    // Small sleep to let thread start and block on reserve().
    std::thread::sleep(std::time::Duration::from_millis(50));
    order.store(2, Ordering::SeqCst);
    mgr.commit(&h1);

    t.join().unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), 2);
}
