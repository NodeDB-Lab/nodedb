use super::*;

#[test]
fn basic_observation() {
    let h = AtomicHistogram::new();
    h.observe(50); // 50µs → falls in ≤50µs bucket
    h.observe(500); // 500µs bucket
    h.observe(5000); // 5ms bucket
    assert_eq!(h.count(), 3);
    assert_eq!(h.sum_us(), 5550);
}

#[test]
fn window_p99_ignores_earlier_slow_samples() {
    let h = AtomicHistogram::new();
    for _ in 0..100 {
        h.observe(800_000);
    }
    let before = h.counts_snapshot();
    for _ in 0..100 {
        h.observe(40);
    }
    let window = h.counts_snapshot().since(&before);
    assert!(
        window.percentile(0.99) <= 50,
        "window={}",
        window.percentile(0.99)
    );
    assert!(h.percentile(0.99) > 500_000);
}

#[test]
fn empty_window_reports_zero() {
    let h = AtomicHistogram::new();
    h.observe(800);
    let snap = h.counts_snapshot();
    assert_eq!(h.counts_snapshot().since(&snap).percentile(0.99), 0);
}

#[test]
fn percentile_estimation() {
    let h = AtomicHistogram::new();
    // All observations in 1ms bucket.
    for _ in 0..100 {
        h.observe(800); // 800µs → ≤1000µs bucket
    }
    let p50 = h.percentile(0.5);
    // Should be somewhere in the 500-1000µs range.
    assert!((500..=1000).contains(&p50), "p50={p50}");
}

#[test]
fn prometheus_output() {
    let h = AtomicHistogram::new();
    h.observe(100);
    h.observe(5000);
    let mut out = String::new();
    h.write_prometheus(&mut out, "nodedb_query_latency_seconds", "Query latency");
    assert!(out.contains("# TYPE nodedb_query_latency_seconds histogram"));
    assert!(out.contains("nodedb_query_latency_seconds_count 2"));
    assert!(out.contains("le=\"+Inf\""));
}

#[test]
fn overflow_beyond_all_buckets() {
    let h = AtomicHistogram::new();
    h.observe(99_000_000); // 99 seconds — beyond all buckets
    assert_eq!(h.count(), 1);
    // None of the fixed buckets should contain it.
    let found_in_bucket = h
        .buckets
        .iter()
        .take(DEFAULT_BUCKETS_US.len())
        .any(|bucket| bucket.load(Ordering::Relaxed) > 0);
    assert!(!found_in_bucket);
}

#[test]
fn empty_histogram() {
    let h = AtomicHistogram::new();
    assert_eq!(h.count(), 0);
    assert_eq!(h.percentile(0.5), 0);
}
