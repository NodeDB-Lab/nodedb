use super::*;

#[test]
fn tenant_quota_check() {
    let q = TenantQuotaMetrics {
        tenant_id: 1,
        memory_bytes_used: 800,
        memory_bytes_limit: 1000,
        storage_bytes_used: 500,
        storage_bytes_limit: 1000,
        qps_current: 50,
        qps_limit: 100,
        connections_active: 5,
        connections_limit: 10,
    };
    assert!(!q.is_over_quota());
    assert_eq!(q.max_utilization_pct(), 80);

    let over = TenantQuotaMetrics {
        memory_bytes_used: 1100,
        ..q
    };
    assert!(over.is_over_quota());
}
