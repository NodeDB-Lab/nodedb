use super::*;
use crate::bridge::dispatch::DATA_PLANE_QUEUE_CAPACITY;

#[test]
fn the_default_tuning_builds_the_shipped_scheduler_config() {
    let config = SchedulerConfig::default();
    assert_eq!(config.channel_capacity, 512);
    assert_eq!(config.txn_deadline_multiplier, 3);
    assert_eq!(config.epoch_duration_ms, 20);
    assert_eq!(config.dependent_read_passive_timeout_ms, 5_000);
    assert_eq!(config.verdict_stall_warn_ms, 5_000);
    assert_eq!(config.catch_up_window, 512);
    assert_eq!(config.restage_attempts, 5);
    assert_eq!(config.restage_backoff_ms, 100);
    assert_eq!(config.parts_spill_threshold_bytes, 256 * 1024);
}

/// Each restage waits twice as long as the one before, up to the cap.
/// A count past the shift width saturates instead of wrapping.
#[test]
fn the_restage_backoff_doubles_per_restage() {
    let config = SchedulerConfig::default();
    assert_eq!(config.restage_backoff(0), Duration::from_millis(100));
    assert_eq!(config.restage_backoff(1), Duration::from_millis(200));
    assert_eq!(config.restage_backoff(4), Duration::from_millis(1_600));
    assert_eq!(config.restage_backoff(20), MAX_RESTAGE_BACKOFF);
    assert_eq!(config.restage_backoff(64), MAX_RESTAGE_BACKOFF);
}

/// The tuning default restates the dispatcher queue capacity, which the
/// tuning crate cannot import. The two must not drift apart.
#[test]
fn the_default_backlog_is_one_dispatcher_queue() {
    assert_eq!(
        CalvinTuning::default().max_inflight_backlog,
        DATA_PLANE_QUEUE_CAPACITY
    );
    assert_eq!(
        SchedulerConfig::default().max_inflight_backlog,
        DATA_PLANE_QUEUE_CAPACITY
    );
}

#[test]
fn tuning_overrides_reach_the_scheduler_config() {
    let tuning = CalvinTuning {
        max_inflight_backlog: 128,
        verdict_stall_warn_ms: 9_000,
        restage_attempts: 2,
        restage_backoff_ms: 7,
        parts_spill_threshold_bytes: 1024,
        ..CalvinTuning::default()
    };
    let sequencer = SequencerConfig {
        epoch_duration: Duration::from_millis(50),
        ..SequencerConfig::default()
    };
    let config = SchedulerConfig::from_tuning(&tuning, &sequencer);
    assert_eq!(config.max_inflight_backlog, 128);
    assert_eq!(config.verdict_stall_warn(), Duration::from_millis(9_000));
    assert_eq!(config.epoch_duration_ms, 50);
    assert_eq!(config.restage_attempts, 2);
    assert_eq!(config.restage_backoff(0), Duration::from_millis(7));
    assert_eq!(config.parts_spill_threshold_bytes, 1024);
}
