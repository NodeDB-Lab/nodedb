use nodedb_types::{DatabaseId, TenantId};

use super::{AdmissionError, AdmissionRegistry};

fn db(n: u64) -> DatabaseId {
    DatabaseId::new(n)
}

fn tenant(n: u64) -> TenantId {
    TenantId::new(n)
}

// ── Database cap tests ────────────────────────────────────────────────────

#[test]
fn no_database_cap_allows_unlimited() {
    let reg = AdmissionRegistry::new();
    // No entry configured → Ok(None).
    let r = reg.try_acquire_database(db(0));
    assert!(r.unwrap().is_none());
    assert_eq!(reg.database_live_connections(db(0)), None);
}

#[test]
fn database_cap_allows_up_to_limit() {
    let reg = AdmissionRegistry::new();
    reg.set_database_limit(db(0), 2);

    let p1 = reg.try_acquire_database(db(0)).unwrap();
    let p2 = reg.try_acquire_database(db(0)).unwrap();
    assert!(p1.is_some());
    assert!(p2.is_some());

    // Third attempt must fail.
    let err = reg.try_acquire_database(db(0)).unwrap_err();
    assert!(matches!(
        err,
        AdmissionError::DatabaseCapExhausted { limit: 2, .. }
    ));

    // Drop one permit — the slot is released.
    drop(p1);
    let p3 = reg.try_acquire_database(db(0)).unwrap();
    assert!(p3.is_some());
}

#[test]
fn separate_databases_do_not_share_a_cap() {
    let reg = AdmissionRegistry::new();
    reg.set_database_limit(db(1), 1);
    reg.set_database_limit(db(2), 1);

    let _a = reg.try_acquire_database(db(1)).unwrap().unwrap();
    assert!(reg.try_acquire_database(db(1)).is_err());

    let b = reg.try_acquire_database(db(2)).unwrap();
    assert!(b.is_some());
    assert_eq!(reg.database_live_connections(db(1)), Some(1));
    assert_eq!(reg.database_live_connections(db(2)), Some(1));
}

// ── Scope teardown tests ──────────────────────────────────────────────────

#[test]
fn clear_database_scope_drops_the_database_and_its_tenants() {
    let reg = AdmissionRegistry::new();
    reg.set_database_limit(db(1), 2);
    reg.set_tenant_limit(db(1), tenant(1), 2);
    reg.set_database_limit(db(2), 2);
    reg.set_tenant_limit(db(2), tenant(1), 2);
    let _held = reg.try_acquire_database(db(1)).unwrap().unwrap();

    reg.clear_database_scope(db(1));

    assert_eq!(reg.database_live_connections(db(1)), None);
    assert_eq!(reg.tenant_live_connections(db(1), tenant(1)), None);
    assert_eq!(reg.database_live_connections(db(2)), Some(0));
    assert_eq!(reg.tenant_live_connections(db(2), tenant(1)), Some(0));
}

#[test]
fn clear_tenant_scope_drops_that_tenant_in_every_database() {
    let reg = AdmissionRegistry::new();
    reg.set_tenant_limit(db(1), tenant(1), 2);
    reg.set_tenant_limit(db(2), tenant(1), 2);
    reg.set_tenant_limit(db(1), tenant(2), 2);

    reg.clear_tenant_scope(tenant(1));

    assert_eq!(reg.tenant_live_connections(db(1), tenant(1)), None);
    assert_eq!(reg.tenant_live_connections(db(2), tenant(1)), None);
    assert_eq!(reg.tenant_live_connections(db(1), tenant(2)), Some(0));
}

// ── Tenant cap tests ──────────────────────────────────────────────────────

#[test]
fn tenant_cap_isolates_tenants() {
    let reg = AdmissionRegistry::new();
    reg.set_database_limit(db(0), 100); // generous DB cap
    reg.set_tenant_limit(db(0), tenant(1), 1);

    // T1 gets its single slot.
    let t1_permit = reg.try_acquire_tenant(db(0), tenant(1)).unwrap();
    assert!(t1_permit.is_some());

    // T1 is now at capacity.
    let err = reg.try_acquire_tenant(db(0), tenant(1)).unwrap_err();
    assert!(matches!(
        err,
        AdmissionError::TenantCapExhausted { limit: 1, .. }
    ));

    // T2 (different tenant) is unaffected.
    let t2_permit = reg.try_acquire_tenant(db(0), tenant(2)).unwrap();
    assert!(t2_permit.is_none()); // T2 has no entry configured → None
}

// ── Resize tests ──────────────────────────────────────────────────────────

#[test]
fn raising_a_live_limit_keeps_existing_permits_counted() {
    let reg = AdmissionRegistry::new();
    reg.set_database_limit(db(7), 2);
    let _p1 = reg.try_acquire_database(db(7)).unwrap().unwrap();
    let _p2 = reg.try_acquire_database(db(7)).unwrap().unwrap();

    reg.set_database_limit(db(7), 4);
    assert_eq!(reg.database_live_connections(db(7)), Some(2));

    let _p3 = reg.try_acquire_database(db(7)).unwrap().unwrap();
    let _p4 = reg.try_acquire_database(db(7)).unwrap().unwrap();
    let err = reg.try_acquire_database(db(7)).unwrap_err();
    assert!(matches!(
        err,
        AdmissionError::DatabaseCapExhausted { limit: 4, .. }
    ));
}

#[test]
fn raising_a_live_tenant_limit_keeps_existing_permits_counted() {
    let reg = AdmissionRegistry::new();
    reg.set_tenant_limit(db(7), tenant(3), 2);
    let _p1 = reg.try_acquire_tenant(db(7), tenant(3)).unwrap().unwrap();
    let _p2 = reg.try_acquire_tenant(db(7), tenant(3)).unwrap().unwrap();

    reg.set_tenant_limit(db(7), tenant(3), 4);
    assert_eq!(reg.tenant_live_connections(db(7), tenant(3)), Some(2));

    let _p3 = reg.try_acquire_tenant(db(7), tenant(3)).unwrap().unwrap();
    let _p4 = reg.try_acquire_tenant(db(7), tenant(3)).unwrap().unwrap();
    let err = reg.try_acquire_tenant(db(7), tenant(3)).unwrap_err();
    assert!(matches!(
        err,
        AdmissionError::TenantCapExhausted { limit: 4, .. }
    ));
}

#[test]
fn lowering_a_limit_below_the_live_count_settles_as_connections_close() {
    let reg = AdmissionRegistry::new();
    reg.set_database_limit(db(9), 5);
    let mut permits = Vec::new();
    for _ in 0..5 {
        permits.push(reg.try_acquire_database(db(9)).unwrap().unwrap());
    }

    reg.set_database_limit(db(9), 2);
    assert!(reg.try_acquire_database(db(9)).is_err());

    // Four connections close: one live, cap two → exactly one slot free.
    permits.truncate(1);
    let _p = reg.try_acquire_database(db(9)).unwrap().unwrap();
    assert_eq!(reg.database_live_connections(db(9)), Some(2));
    assert!(reg.try_acquire_database(db(9)).is_err());
}

#[test]
fn clearing_a_limit_keeps_counting_live_connections() {
    let reg = AdmissionRegistry::new();
    reg.set_database_limit(db(4), 2);
    let _p1 = reg.try_acquire_database(db(4)).unwrap().unwrap();
    let _p2 = reg.try_acquire_database(db(4)).unwrap().unwrap();

    // Uncapped acquisitions still take a permit.
    reg.set_database_limit(db(4), 0);
    let _p3 = reg.try_acquire_database(db(4)).unwrap().unwrap();
    assert_eq!(reg.database_live_connections(db(4)), Some(3));

    // Re-applying a cap counts the three live connections against it.
    reg.set_database_limit(db(4), 5);
    assert_eq!(reg.database_live_connections(db(4)), Some(3));
    let _p4 = reg.try_acquire_database(db(4)).unwrap().unwrap();
    let _p5 = reg.try_acquire_database(db(4)).unwrap().unwrap();
    let err = reg.try_acquire_database(db(4)).unwrap_err();
    assert!(matches!(
        err,
        AdmissionError::DatabaseCapExhausted { limit: 5, .. }
    ));
}

#[test]
fn clearing_a_limit_with_no_live_permits_drops_the_entry() {
    let reg = AdmissionRegistry::new();
    reg.set_database_limit(db(5), 1);
    reg.set_database_limit(db(5), 0);

    assert_eq!(reg.database_live_connections(db(5)), None);
    assert!(reg.try_acquire_database(db(5)).unwrap().is_none());
}

#[test]
fn clearing_a_tenant_limit_with_no_live_permits_drops_the_entry() {
    let reg = AdmissionRegistry::new();
    reg.set_tenant_limit(db(5), tenant(8), 1);
    reg.set_tenant_limit(db(5), tenant(8), 0);

    assert_eq!(reg.tenant_live_connections(db(5), tenant(8)), None);
    assert!(reg.try_acquire_tenant(db(5), tenant(8)).unwrap().is_none());
}

#[test]
fn concurrent_acquire_during_shrink_never_exceeds_new_cap() {
    use std::sync::{Arc, Barrier};

    for _ in 0..32 {
        let reg = Arc::new(AdmissionRegistry::new());
        reg.set_database_limit(db(11), 8);
        let mut held: Vec<_> = (0..8)
            .map(|_| reg.try_acquire_database(db(11)).unwrap().unwrap())
            .collect();
        reg.set_database_limit(db(11), 2);
        // Drop 6 permits -> live count drops from 8 to 2 (zero free slots under cap 2).
        held.truncate(2);

        let barrier = Arc::new(Barrier::new(9));
        let mut handles = Vec::new();
        for _ in 0..8 {
            let reg = Arc::clone(&reg);
            let barrier = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                reg.try_acquire_database(db(11)).ok().flatten()
            }));
        }
        barrier.wait();
        let acquired: Vec<_> = handles
            .into_iter()
            .filter_map(|h| h.join().unwrap())
            .collect();
        assert!(
            acquired.is_empty(),
            "no connection may acquire above shrunk cap of 2"
        );
        assert_eq!(reg.database_live_connections(db(11)), Some(2));
        // Drop one of the two held permits -> exactly one slot opens.
        held.truncate(1);
        let extra = reg.try_acquire_database(db(11)).unwrap();
        assert!(extra.is_some());
        assert!(reg.try_acquire_database(db(11)).is_err());
    }
}
