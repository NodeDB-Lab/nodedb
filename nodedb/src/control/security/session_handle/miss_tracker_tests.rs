use std::panic::{AssertUnwindSafe, catch_unwind};

use super::*;

#[test]
fn counter_increments_per_tenant() {
    let c = TenantMissCounters::default();
    c.increment(TenantId::new(1));
    c.increment(TenantId::new(1));
    c.increment(TenantId::new(2));
    assert_eq!(c.get(TenantId::new(1)), 2);
    assert_eq!(c.get(TenantId::new(2)), 1);
    assert_eq!(c.get(TenantId::new(3)), 0);
}

#[test]
fn miss_counter_and_spike_detector_survive_panics_while_write_locked() {
    let counters = TenantMissCounters::default();
    let tenant_id = TenantId::new(9);
    counters.increment(tenant_id);
    let counter_panic = catch_unwind(AssertUnwindSafe(|| {
        let _map = counters.by_tenant.write();
        panic!("simulated interrupted miss-counter update");
    }));
    assert!(counter_panic.is_err());
    counters.increment(tenant_id);
    assert_eq!(counters.get(tenant_id), 2);

    let detector = PerConnectionSpikeDetector::new(2, Duration::from_secs(60));
    let now = Instant::now();
    assert_eq!(detector.record_at("conn", now), SpikeOutcome::Quiet);
    let detector_panic = catch_unwind(AssertUnwindSafe(|| {
        let _map = detector.state.write();
        panic!("simulated interrupted spike-detector update");
    }));
    assert!(detector_panic.is_err());
    // The earlier miss remains counted, so the threshold is still enforced.
    assert_eq!(
        detector.record_at("conn", now + Duration::from_millis(1)),
        SpikeOutcome::Fired
    );
    // Subsequent mutation can clear the connection-local state.
    detector.forget("conn");
    assert_eq!(
        detector.record_at("conn", now + Duration::from_millis(2)),
        SpikeOutcome::Quiet
    );
}

#[test]
fn spike_fires_once_per_sustained_spike() {
    let d = PerConnectionSpikeDetector::new(3, Duration::from_secs(60));
    assert_eq!(d.record("c"), SpikeOutcome::Quiet);
    assert_eq!(d.record("c"), SpikeOutcome::Quiet);
    assert_eq!(d.record("c"), SpikeOutcome::Fired);
    // Subsequent misses in the same active spike stay quiet.
    assert_eq!(d.record("c"), SpikeOutcome::Quiet);
    assert_eq!(d.record("c"), SpikeOutcome::Quiet);
}

#[test]
fn spike_rearms_after_window_empties() {
    let d = PerConnectionSpikeDetector::new(2, Duration::from_millis(50));
    let t0 = Instant::now();
    d.record_at("c", t0);
    assert_eq!(d.record_at("c", t0), SpikeOutcome::Fired);
    // Let the window elapse fully.
    let later = t0 + Duration::from_millis(200);
    // First record after the gap: window is empty → evicts both, pushes 1.
    assert_eq!(d.record_at("c", later), SpikeOutcome::Quiet);
    // Build up another spike.
    assert_eq!(
        d.record_at("c", later + Duration::from_millis(1)),
        SpikeOutcome::Fired
    );
}
