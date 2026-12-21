use super::*;
use std::thread;
use std::time::Duration;

#[test]
fn observe_increments_total_and_latency() {
    let m = PerVShardMetrics::new(7);
    assert_eq!(m.requests_total(), 0);
    m.observe(100);
    m.observe(500);
    assert_eq!(m.requests_total(), 2);
    let s = m.snapshot();
    assert_eq!(s.vshard_id, 7);
    assert_eq!(s.latency_count, 2);
    assert_eq!(s.latency_sum_us, 600);
}

#[test]
fn qps_computes_after_window_elapses() {
    let m = PerVShardMetrics::new(0);
    // Burst observations in the initial window.
    for _ in 0..50 {
        m.observe(10);
    }
    // Before the 1-second window closes, recent qps is still 0.
    assert_eq!(m.qps(), 0.0);
    thread::sleep(Duration::from_millis(1_100));
    // Next observation closes the previous window.
    m.observe(10);
    let qps = m.qps();
    assert!(qps > 0.0, "qps should have been computed, got {qps}");
}

#[test]
fn registry_is_lazy_and_deterministic() {
    let reg = PerVShardMetricsRegistry::new();
    reg.observe(3, 100);
    reg.observe(1, 200);
    reg.observe(3, 300);
    let all = reg.all_snapshots();
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].vshard_id, 1);
    assert_eq!(all[1].vshard_id, 3);
    assert_eq!(all[1].requests_total, 2);
}

#[test]
fn render_prom_emits_every_vshard_for_every_metric() {
    let reg = PerVShardMetricsRegistry::new();
    reg.observe(2, 500);
    reg.observe(4, 1_500);
    let mut out = String::new();
    reg.render_prom(&mut out);
    assert!(out.contains("nodedb_vshard_requests_total{vshard_id=\"2\"} 1"));
    assert!(out.contains("nodedb_vshard_requests_total{vshard_id=\"4\"} 1"));
    assert!(out.contains("nodedb_vshard_qps{vshard_id=\"2\"}"));
    assert!(out.contains("nodedb_vshard_latency_p99_seconds{vshard_id=\"4\"}"));
}

#[test]
fn render_prom_empty_registry_writes_nothing() {
    let reg = PerVShardMetricsRegistry::new();
    let mut out = String::new();
    reg.render_prom(&mut out);
    assert!(out.is_empty());
}
