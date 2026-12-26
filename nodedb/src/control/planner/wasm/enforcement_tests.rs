use super::*;

const T: TenantId = TenantId::new(1);
const DB: DatabaseId = DatabaseId::DEFAULT;

fn with_limits(max_invocations: Option<u64>, max_fuel: Option<u64>) -> WasmQuotaEnforcer {
    WasmQuotaEnforcer::new(QuotaLimits {
        max_invocations,
        max_fuel,
    })
}

#[test]
fn the_invocation_quota_covers_all_functions_of_a_tenant() {
    let e = with_limits(Some(2), None);
    let _a = e.reserve(T, DB, "f1", 1).expect("first");
    let _b = e.reserve(T, DB, "f2", 1).expect("second");
    assert!(e.reserve(T, DB, "f3", 1).is_err());
    assert!(e.reserve(TenantId::new(2), DB, "f1", 1).is_ok());
}

#[test]
fn a_running_call_holds_its_fuel_budget() {
    let e = with_limits(None, Some(100));
    let running = e.reserve(T, DB, "f", 80).expect("first");
    assert!(e.reserve(T, DB, "g", 80).is_err(), "80 + 80 passes 100");
    e.settle(running, 10);
    assert_eq!(e.get_tenant_usage(T).fuel_consumed, 10);
    assert!(e.reserve(T, DB, "g", 80).is_ok());
}

#[test]
fn a_refused_call_takes_nothing() {
    let e = with_limits(None, Some(100));
    assert!(e.reserve(T, DB, "f", 101).is_err());
    assert_eq!(e.get_tenant_usage(T).invocations, 0);
}

#[test]
fn usage_is_counted_per_database() {
    let e = with_limits(None, None);
    let _a = e.reserve(T, DB, "f", 5).expect("reserve");
    assert_eq!(e.get_usage(T, DB, "f").fuel_consumed, 5);
    assert_eq!(e.get_usage(T, DatabaseId::new(9), "f").invocations, 0);
    e.clear();
    assert_eq!(e.get_tenant_usage(T).invocations, 0);
}

#[test]
fn a_call_from_before_a_reset_returns_nothing_to_the_new_window() {
    let e = with_limits(None, None);
    let old = e.reserve(T, DB, "f", 100).expect("old window");
    e.clear();
    let _new = e.reserve(T, DB, "f", 50).expect("new window");
    e.settle(old, 10);
    assert_eq!(e.get_tenant_usage(T).fuel_consumed, 50);
    assert_eq!(e.get_usage(T, DB, "f").fuel_consumed, 50);
}

#[test]
fn a_fuel_sum_past_the_integer_range_is_refused() {
    let e = with_limits(None, Some(u64::MAX));
    let _held = e.reserve(T, DB, "f", u64::MAX).expect("the whole quota");
    assert!(e.reserve(T, DB, "f", 1).is_err());
}
