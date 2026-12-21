use super::*;

fn unlimited() -> WasmQuotaEnforcer {
    WasmQuotaEnforcer::default()
}

fn with_limits(max_inv: Option<u64>, max_fuel: Option<u64>) -> WasmQuotaEnforcer {
    WasmQuotaEnforcer::new(QuotaLimits {
        max_invocations: max_inv,
        max_fuel,
    })
}

#[test]
fn unlimited_always_passes() {
    let e = unlimited();
    assert!(e.check(1, "add").is_ok());
    assert!(e.record(1, "add", 1_000_000).is_ok());
    assert!(e.check(1, "add").is_ok());
}

#[test]
fn invocation_quota_enforced_on_check() {
    let e = with_limits(Some(2), None);
    e.record(1, "f", 100).unwrap();
    e.record(1, "f", 100).unwrap();
    // Two invocations recorded — next check must reject.
    assert!(e.check(1, "f").is_err());
}

#[test]
fn fuel_quota_enforced_on_record() {
    let e = with_limits(None, Some(500));
    e.record(1, "f", 300).unwrap();
    // 300 + 300 = 600 > 500 → reject.
    assert!(e.record(1, "f", 300).is_err());
}

#[test]
fn fuel_within_limit_passes() {
    let e = with_limits(None, Some(1000));
    assert!(e.record(1, "f", 400).is_ok());
    assert!(e.record(1, "f", 400).is_ok());
    // 800 total, still under 1000.
    assert!(e.check(1, "f").is_ok());
}

#[test]
fn tenant_isolation() {
    let e = with_limits(Some(1), None);
    e.record(1, "f", 100).unwrap();
    // Tenant 1 is at quota, tenant 2 is unaffected.
    assert!(e.check(1, "f").is_err());
    assert!(e.check(2, "f").is_ok());
}

#[test]
fn per_tenant_override() {
    let e = with_limits(Some(1), None);
    e.set_tenant_limits(
        42,
        QuotaLimits {
            max_invocations: Some(100),
            max_fuel: None,
        },
    );
    // Tenant 42 has a higher limit.
    for _ in 0..50 {
        e.record(42, "f", 0).unwrap();
    }
    assert!(e.check(42, "f").is_ok());
}

#[test]
fn usage_query_correct() {
    let e = unlimited();
    e.record(1, "add", 500).unwrap();
    e.record(1, "add", 300).unwrap();
    e.record(1, "mul", 100).unwrap();

    let add = e.get_usage(1, "add");
    assert_eq!(add.invocations, 2);
    assert_eq!(add.fuel_consumed, 800);

    let mul = e.get_usage(1, "mul");
    assert_eq!(mul.invocations, 1);
    assert_eq!(mul.fuel_consumed, 100);
}

#[test]
fn tenant_usage_list() {
    let e = unlimited();
    e.record(1, "a", 10).unwrap();
    e.record(1, "b", 20).unwrap();
    e.record(2, "c", 30).unwrap();

    let t1 = e.get_tenant_usage(1);
    assert_eq!(t1.len(), 2);
    let t2 = e.get_tenant_usage(2);
    assert_eq!(t2.len(), 1);
}

#[test]
fn clear_resets_counters() {
    let e = with_limits(Some(1), None);
    e.record(1, "f", 100).unwrap();
    assert!(e.check(1, "f").is_err());
    e.clear();
    assert!(e.check(1, "f").is_ok());
}

#[test]
fn fuel_quota_enforced_on_check_without_invocation_limit() {
    let e = with_limits(None, Some(500));
    assert!(e.record(1, "f", 500).is_ok());
    assert!(matches!(
        e.check(1, "f"),
        Err(crate::Error::ExecutionLimitExceeded { .. })
    ));

    let e_both = with_limits(Some(10), Some(500));
    assert!(matches!(
        e_both.record(2, "f", 600),
        Err(crate::Error::ExecutionLimitExceeded { .. })
    ));
    assert!(matches!(
        e_both.check(2, "f"),
        Err(crate::Error::ExecutionLimitExceeded { .. })
    ));
}

#[test]
fn fuel_rejected_record_updates_invocations_and_fuel() {
    let e = with_limits(Some(2), Some(500));
    e.record(1, "f", 300).unwrap();
    let err = e.record(1, "f", 300).unwrap_err();
    assert!(matches!(err, crate::Error::ExecutionLimitExceeded { .. }));

    let usage = e.get_usage(1, "f");
    assert_eq!(usage.invocations, 2);
    assert_eq!(usage.fuel_consumed, 600);
    assert!(matches!(
        e.check(1, "f"),
        Err(crate::Error::ExecutionLimitExceeded { .. })
    ));
}
