use super::*;
use std::sync::Arc;

fn tracker() -> Arc<MaintenanceBudgetTracker> {
    Arc::new(MaintenanceBudgetTracker::new())
}

#[test]
fn cumulative_lease_secs_accumulate_per_database() {
    let t = tracker();
    let a = DatabaseId::new(10);
    let b = DatabaseId::new(11);
    {
        let _la = t.try_acquire(a, 0.0).unwrap();
        let _lb = t.try_acquire(b, 0.0).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    {
        let _la = t.try_acquire(a, 0.0).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let snap: std::collections::HashMap<_, _> =
        t.cumulative_lease_secs_snapshot().into_iter().collect();
    assert_eq!(snap.len(), 2);
    assert!(snap[&a] >= 0.04);
    assert!(snap[&b] >= 0.02);
    assert!(snap[&a] > snap[&b]);

    t.clear_database(a);
    let snap: std::collections::HashMap<_, _> =
        t.cumulative_lease_secs_snapshot().into_iter().collect();
    assert!(!snap.contains_key(&a));
    assert!(snap.contains_key(&b));
}

#[test]
fn over_cap_defers() {
    let t = tracker();
    let db = DatabaseId::new(1);
    // 10% of 60s = 6s cap per minute.
    t.set_cap(db, 10);

    // Consume the full cap via direct window writes.
    {
        let now = current_secs();
        let mut inner = t.inner.lock().unwrap();
        inner.window_for_mut(db).record(now, 6.0);
    }

    // Next acquire must be deferred.
    assert!(t.try_acquire(db, 0.1).is_none());
}

#[test]
fn non_finite_estimate_does_not_pass_an_exhausted_cap() {
    let t = tracker();
    let db = DatabaseId::new(4);
    t.set_cap(db, 10);
    {
        let now = current_secs();
        let mut inner = t.inner.lock().unwrap();
        inner.window_for_mut(db).record(now, 7.0);
    }
    assert!(t.try_acquire(db, f64::NEG_INFINITY).is_none());
    assert!(t.try_acquire(db, f64::NAN).is_none());
}

#[test]
fn acquire_within_cap() {
    let t = tracker();
    let db = DatabaseId::new(2);
    t.set_cap(db, 50); // 30s cap
    // 5s estimated — well within 30s.
    assert!(t.try_acquire(db, 5.0).is_some());
}

#[test]
fn no_cap_is_infinite() {
    let t = tracker();
    let db = DatabaseId::new(3);
    // maintenance_cpu_pct = 0 → no cap.
    t.set_cap(db, 0);
    // Should succeed regardless.
    assert!(t.try_acquire(db, 1_000_000.0).is_some());
}

#[test]
fn lease_drop_records_actual() {
    let t = tracker();
    let db = DatabaseId::new(4);
    t.set_cap(db, 100); // 60s cap

    {
        let _lease = t.try_acquire(db, 5.0).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(10));
        // Drop here records actual ~0.01s.
    }

    // Window should have ~0.01s, which is much less than 60s.
    {
        let now = current_secs();
        let mut inner = t.inner.lock().unwrap();
        inner.window_for_mut(db).advance(now);
        let total = inner.window_for_mut(db).window_total();
        assert!(total > 0.0, "lease drop should have recorded elapsed time");
        assert!(total < 1.0, "elapsed should be under 1s");
    }
}

#[test]
fn window_resets_after_sixty_seconds() {
    let t = tracker();
    let db = DatabaseId::new(5);
    t.set_cap(db, 10); // 6s cap

    // Inject 6s of consumption 61 seconds in the past.
    {
        let now = current_secs();
        let past = now.saturating_sub(61);
        let mut inner = t.inner.lock().unwrap();
        inner.window_for_mut(db).record(past, 6.0);
    }

    // After 61s have elapsed, the window should have rolled off.
    // A fresh advance will clear those buckets.
    let lease = t.try_acquire(db, 5.9); // 5.9 ≤ 6.0 cap, old data gone
    assert!(
        lease.is_some(),
        "old consumption should have expired out of the window"
    );
}

#[test]
fn overlapping_leases_reserve_estimated_time() {
    let t = tracker();
    let db = DatabaseId::new(20);
    t.set_cap(db, 10); // 6s cap

    let first = t.try_acquire(db, 4.0).expect("first fits");
    assert!(
        t.try_acquire(db, 3.0).is_none(),
        "overlapping lease exceeding cap minus reservation must defer"
    );
    let second = t.try_acquire(db, 2.0).expect("exact remaining fits");
    drop(first);
    drop(second);
    assert!(t.try_acquire(db, 5.0).is_some());
}

#[test]
fn lease_dropped_after_clear_database_does_not_recreate_state() {
    let t = tracker();
    let db = DatabaseId::new(21);
    t.set_cap(db, 10);
    let stale = t.try_acquire(db, 4.0).expect("lease");
    t.clear_database(db);
    drop(stale);

    let inner = t.inner.lock().unwrap();
    assert!(!inner.windows.contains_key(&db));
    assert!(!inner.lease_micros.contains_key(&db));
    assert!(!inner.reserved_secs.contains_key(&db));
    assert!(!inner.generations.contains_key(&db));
}

#[test]
fn stale_lease_does_not_affect_recreated_database_with_same_id() {
    let t = tracker();
    let db = DatabaseId::new(22);
    t.set_cap(db, 10);
    let stale = t.try_acquire(db, 4.0).expect("old lease");
    t.clear_database(db);
    t.set_cap(db, 10);
    let fresh = t.try_acquire(db, 3.0).expect("new lease");
    drop(stale);
    assert_eq!(
        t.inner.lock().unwrap().reserved_secs.get(&db).copied(),
        Some(3.0)
    );
    assert!(t.cumulative_lease_secs_snapshot().is_empty());
    drop(fresh);
}
