use super::*;

#[test]
fn a_single_active_tenant_holds_the_whole_capacity() {
    let mut tenants = TenantInflight::new(8);
    tenants.admit(1, 10);
    assert_eq!(tenants.cap(), 8);
    assert_eq!(tenants.at_cap(1), None);
}

#[test]
fn a_second_active_tenant_halves_the_cap_and_its_exit_restores_it() {
    let mut tenants = TenantInflight::new(8);
    tenants.admit(1, 10);
    tenants.admit(2, 20);
    assert_eq!(tenants.cap(), 4);

    assert!(tenants.release(20));
    assert_eq!(tenants.cap(), 8);
    assert_eq!(tenants.inflight(2), 0);
}

#[test]
fn a_lower_cap_keeps_every_admitted_slot() {
    let mut tenants = TenantInflight::new(8);
    for request_id in 0..6 {
        tenants.admit(1, request_id);
    }
    tenants.admit(2, 100);
    assert_eq!(tenants.cap(), 4);
    assert_eq!(tenants.inflight(1), 6, "admitted requests stay in flight");
    assert_eq!(
        tenants.at_cap(1),
        Some(TenantAtCap {
            inflight: 6,
            cap: 4
        })
    );
    for request_id in 0..6 {
        assert!(tenants.release(request_id));
    }
    assert_eq!(tenants.inflight(1), 0);
}

#[test]
fn the_cap_never_falls_below_the_floor() {
    let mut tenants = TenantInflight::new(4);
    for tenant_id in 0..10 {
        tenants.admit(tenant_id, tenant_id);
    }
    assert_eq!(tenants.cap(), MIN_TENANT_CAP);
}

#[test]
fn releasing_an_unknown_request_frees_nothing() {
    let mut tenants = TenantInflight::new(8);
    assert!(!tenants.release(42));
    tenants.admit(1, 10);
    assert!(tenants.release(10));
    assert!(!tenants.release(10));
    assert_eq!(tenants.tenant_of(10), None);
}

#[test]
fn a_dispatcher_with_no_capacity_has_no_cap() {
    let mut tenants = TenantInflight::new(0);
    tenants.admit(1, 10);
    assert_eq!(tenants.at_cap(1), None);
}
