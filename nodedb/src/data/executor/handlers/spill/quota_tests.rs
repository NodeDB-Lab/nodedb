use super::*;

#[test]
fn quota_enforcement_maps_to_execution_limit_and_releases_to_zero() {
    let metrics = Arc::new(SystemMetrics::new());
    let tracker = Arc::new(SpillQuotaTracker::new(0, Some(Arc::clone(&metrics))));
    let t1 = TenantId::new(11);
    tracker.set_tenant_limit(t1, 100);

    let mut lease = tracker.lease(t1, true);
    lease.try_charge(60).expect("within limit");
    assert_eq!(tracker.active_bytes(t1), 60);
    assert_eq!(metrics.txn_spill_bytes_total.load(Ordering::Relaxed), 60);
    assert_eq!(metrics.txn_spill_active_bytes.load(Ordering::Relaxed), 60);

    let err = lease.try_charge(50).expect_err("110 > 100 must refuse");
    assert!(matches!(
        err,
        SpillError::QuotaExceeded {
            tenant_id: 11,
            used: 60,
            requested: 50,
            limit: 100,
        }
    ));
    assert!(matches!(
        crate::Error::from(err),
        crate::Error::ExecutionLimitExceeded { .. }
    ));
    assert_eq!(
        metrics
            .txn_spill_quota_rejections_total
            .load(Ordering::Relaxed),
        1
    );
    assert_eq!(tracker.active_bytes(t1), 60);

    lease.release(20);
    assert_eq!(tracker.active_bytes(t1), 40);
    assert_eq!(metrics.txn_spill_active_bytes.load(Ordering::Relaxed), 40);

    drop(lease);
    assert_eq!(tracker.active_bytes(t1), 0);
    assert_eq!(metrics.txn_spill_active_bytes.load(Ordering::Relaxed), 0);
    assert_eq!(metrics.txn_spill_bytes_total.load(Ordering::Relaxed), 60);
}

#[test]
fn non_enforcing_lease_accounts_past_limit() {
    let metrics = Arc::new(SystemMetrics::new());
    let tracker = Arc::new(SpillQuotaTracker::new(50, Some(Arc::clone(&metrics))));
    let t1 = TenantId::new(7);

    let mut lease = tracker.lease(t1, false);
    lease
        .try_charge(128)
        .expect("enforce = false never refuses");
    assert_eq!(tracker.active_bytes(t1), 128);
    assert_eq!(
        metrics
            .txn_spill_quota_rejections_total
            .load(Ordering::Relaxed),
        0
    );

    let mut prom = String::new();
    tracker.write_prometheus(&mut prom);
    assert!(prom.contains("nodedb_tenant_spill_active_bytes{tenant=\"7\"} 128"));

    drop(lease);
    assert_eq!(tracker.active_bytes(t1), 0);
}

#[test]
fn multi_tenant_isolation_and_default_fallback() {
    let tracker = Arc::new(SpillQuotaTracker::new(80, None));
    let t1 = TenantId::new(1);
    let t2 = TenantId::new(2);
    tracker.set_tenant_limit(t1, 40);

    let mut l1 = tracker.lease(t1, true);
    let mut l2 = tracker.lease(t2, true);
    l1.try_charge(40).expect("t1 uses its override limit");
    assert!(l1.try_charge(1).is_err());

    // t2 keeps the node default limit of 80.
    l2.try_charge(70).expect("t2 unaffected by t1 override");
    assert_eq!(tracker.active_bytes(t1), 40);
    assert_eq!(tracker.active_bytes(t2), 70);

    // Removing t1 override falls back to default 80.
    tracker.remove_tenant_limit(t1);
    l1.try_charge(30).expect("t1 inherits default 80");
    assert_eq!(tracker.active_bytes(t1), 70);

    // Dropping leases returns both counters to zero.
    drop(l1);
    drop(l2);
    assert_eq!(tracker.snapshot_tenant_usage(), vec![(t1, 0), (t2, 0)]);
}
