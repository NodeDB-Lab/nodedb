use super::*;

#[test]
fn counter_increments() {
    let m = AuthMetrics::new();
    m.record_auth_success("jwt");
    m.record_auth_success("jwt");
    m.record_auth_failure("password");

    assert_eq!(m.auth_success_jwt.load(Ordering::Relaxed), 2);
    assert_eq!(m.auth_failure_password.load(Ordering::Relaxed), 1);
}

#[test]
fn histogram_bucketing() {
    let m = AuthMetrics::new();
    let start = Instant::now();
    // Immediate → <1ms bucket.
    AuthMetrics::record_duration(&m.jwt_validation_buckets, start);
    assert!(m.jwt_validation_buckets[0].load(Ordering::Relaxed) > 0);
}

#[test]
fn anomaly_detection() {
    let m = AuthMetrics::new();
    for _ in 0..50 {
        m.record_auth_failure("password");
    }
    assert!(m.failed_login_spike(10));
    assert!(!m.failed_login_spike(100));
}

#[test]
fn circuit_breaker() {
    let m = AuthMetrics::new();
    assert!(!m.is_jwks_circuit_open());
    m.open_jwks_circuit();
    assert!(m.is_jwks_circuit_open());
    m.close_jwks_circuit();
    assert!(!m.is_jwks_circuit_open());
}

#[test]
fn prometheus_export() {
    let m = AuthMetrics::new();
    m.record_auth_success("jwt");
    m.rls_denied_total.fetch_add(5, Ordering::Relaxed);
    let output = m.to_prometheus();
    assert!(output.contains("nodedb_auth_success_total{method=\"jwt\"} 1"));
    assert!(output.contains("nodedb_rls_denied_total 5"));
    assert!(output.contains("nodedb_jwt_validation_duration_seconds_bucket"));
}
