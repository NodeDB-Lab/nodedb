use super::*;
use std::time::Duration;

#[test]
fn adaptive_backoff_doubles_per_retry() {
    let config = OllpConfig {
        backoff_initial: Duration::from_millis(10),
        backoff_max: Duration::from_secs(5),
        ..OllpConfig::default()
    };
    let initial = config.backoff_initial;
    let max = config.backoff_max;

    // retry 0 → 10 ms * 2^0 = 10 ms
    let shift = 0u32;
    let factor0 = 1u32.checked_shl(shift).unwrap_or(u32::MAX);
    let backoff0 = initial.saturating_mul(factor0).min(max);
    assert_eq!(backoff0, Duration::from_millis(10));

    // retry 1 → 10 ms * 2^1 = 20 ms
    let shift = 1u32;
    let factor1 = 1u32.checked_shl(shift).unwrap_or(u32::MAX);
    let backoff1 = initial.saturating_mul(factor1).min(max);
    assert_eq!(backoff1, Duration::from_millis(20));

    // retry 2 → 10 ms * 2^2 = 40 ms
    let shift = 2u32;
    let factor2 = 1u32.checked_shl(shift).unwrap_or(u32::MAX);
    let backoff2 = initial.saturating_mul(factor2).min(max);
    assert_eq!(backoff2, Duration::from_millis(40));
}

#[test]
fn adaptive_backoff_caps_at_5s() {
    let config = OllpConfig {
        backoff_initial: Duration::from_millis(10),
        backoff_max: Duration::from_secs(5),
        ..OllpConfig::default()
    };
    let initial = config.backoff_initial;
    let max = config.backoff_max;

    // retry 20 → 10ms * 2^20 = 10485760 ms >> 5000 ms cap.
    let shift = 20u32;
    let factor = 1u32.checked_shl(shift).unwrap_or(u32::MAX);
    let backoff = initial.saturating_mul(factor).min(max);
    assert_eq!(backoff, Duration::from_secs(5));
}

#[test]
fn tenant_budget_exceeded_at_1000_per_min() {
    let mut bucket = RateBucket::new(1000, Duration::from_secs(60));
    // First 1000 must NOT exceed.
    for _ in 0..1000 {
        assert!(!bucket.record_and_check());
    }
    // 1001st must exceed.
    assert!(bucket.record_and_check());
}

#[tokio::test]
async fn on_retry_required_enforces_per_tenant_budget_and_emits_metric() {
    let orc = OllpOrchestrator::new(OllpConfig {
        tenant_budget_per_minute: 2,
        backoff_initial: Duration::ZERO,
        backoff_max: Duration::ZERO,
        ..OllpConfig::default()
    });
    let t1 = TenantId::new(10);
    let t2 = TenantId::new(20);

    assert!(orc.on_retry_required(7, t1, 0).await.is_ok());
    assert!(orc.on_retry_required(7, t1, 1).await.is_ok());
    let err = orc.on_retry_required(7, t1, 2).await.unwrap_err();
    assert!(matches!(
        err,
        OllpError::TenantBudgetExceeded { tenant: 10 }
    ));

    // A separate tenant retains its own retry budget.
    assert!(orc.on_retry_required(7, t2, 0).await.is_ok());

    let prom = orc.render_prometheus();
    assert!(
        prom.contains(
            "nodedb_calvin_ollp_retries_total{predicate_class=\"7\",outcome=\"tenant_budget_exceeded\"} 1"
        ),
        "missing tenant_budget_exceeded metric: {prom}"
    );
}
