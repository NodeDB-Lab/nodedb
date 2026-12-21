use super::*;

#[test]
fn metrics_basic() {
    let m = CrossShardMetrics::new();
    m.record_sent();
    m.record_sent();
    m.record_delivered(1000);
    m.record_retry();
    m.record_duplicate();
    m.record_dlq();
    m.record_failure();

    let snap = m.snapshot();
    assert_eq!(snap.writes_sent, 2);
    assert_eq!(snap.writes_delivered, 1);
    assert_eq!(snap.retries, 1);
    assert_eq!(snap.duplicates_dropped, 1);
    assert_eq!(snap.dlq_enqueued, 1);
    assert_eq!(snap.delivery_failures, 1);
    assert_eq!(snap.avg_latency_us, 1000);
}

#[test]
fn avg_latency_multiple_samples() {
    let m = CrossShardMetrics::new();
    m.record_delivered(100);
    m.record_delivered(200);
    m.record_delivered(300);
    assert_eq!(m.avg_latency_us(), 200);
}

#[test]
fn avg_latency_zero_samples() {
    let m = CrossShardMetrics::new();
    assert_eq!(m.avg_latency_us(), 0);
}
