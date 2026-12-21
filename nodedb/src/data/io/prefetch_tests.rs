use super::*;

#[test]
fn fault_counter_basics() {
    let counter = FaultCounter::new(0, 10);
    assert!(!counter.is_degraded());
    assert_eq!(counter.total_faults(), 0);

    for _ in 0..10 {
        counter.record_fault();
    }
    assert!(counter.is_degraded());
    assert_eq!(counter.total_faults(), 10);

    counter.snapshot();
    assert!(!counter.is_degraded());
    assert_eq!(counter.interval_faults(), 0);
}

#[test]
fn prefetch_hit_rate() {
    let counter = FaultCounter::new(0, 100);
    for _ in 0..100 {
        counter.record_prefetch();
    }
    for _ in 0..10 {
        counter.record_miss();
    }
    let rate = counter.hit_rate();
    assert!((rate - 0.9).abs() < 0.01, "hit_rate: {rate}");
    assert!((counter.miss_rate() - 0.1).abs() < 0.01);
}

#[test]
fn prefetch_pages_null_safe() {
    // Should not crash on null pointer.
    prefetch_pages(std::ptr::null(), 0);
    prefetch_pages(std::ptr::null(), 4096);
}

#[test]
fn read_majflt() {
    // On Linux, this should return Some.
    #[cfg(target_os = "linux")]
    {
        let faults = FaultCounter::read_process_majflt();
        assert!(faults.is_some());
    }
}
