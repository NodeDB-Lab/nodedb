use super::*;

#[test]
fn dispatch_count_increments() {
    let m = SchedulerMetrics::new();
    assert_eq!(m.dispatch_count.load(Ordering::Relaxed), 0);
    m.record_dispatch();
    m.record_dispatch();
    assert_eq!(m.dispatch_count.load(Ordering::Relaxed), 2);
}

#[test]
fn lock_wait_ms_records_correctly() {
    let m = SchedulerMetrics::new();
    m.record_lock_wait_ms(10);
    m.record_lock_wait_ms(25);
    assert_eq!(m.lock_wait_ms_total.load(Ordering::Relaxed), 35);
}
