use super::*;

#[test]
fn advance_monotonically() {
    let tracker = WatermarkTracker::new();
    tracker.advance(0, 100, 1000);
    tracker.advance(0, 200, 2000);
    tracker.advance(0, 150, 1500); // LSN doesn't go backwards.

    assert_eq!(tracker.partition_watermark(0), 200);
}

#[test]
fn global_watermark_is_min() {
    let tracker = WatermarkTracker::new();
    tracker.advance(0, 100, 1000);
    tracker.advance(1, 200, 2000);
    tracker.advance(2, 50, 500);

    assert_eq!(tracker.global_watermark(), 50);
    assert_eq!(tracker.global_watermark_event_time(), 500);

    tracker.advance(2, 300, 3000);
    assert_eq!(tracker.global_watermark(), 100);
    assert_eq!(tracker.global_watermark_event_time(), 1000);
}

#[test]
fn unknown_partition_returns_zero() {
    let tracker = WatermarkTracker::new();
    assert_eq!(tracker.partition_watermark(99), 0);
}

#[test]
fn all_partitions_sorted() {
    let tracker = WatermarkTracker::new();
    tracker.advance(2, 200, 2000);
    tracker.advance(0, 100, 1000);
    tracker.advance(1, 150, 1500);

    let all = tracker.all_partitions();
    assert_eq!(all, vec![(0, 100), (1, 150), (2, 200)]);
}

#[test]
fn event_time_tracks_independently() {
    let tracker = WatermarkTracker::new();
    tracker.advance(0, 100, 5000);
    tracker.advance(1, 200, 3000); // Higher LSN but lower event_time.

    // Global event_time is min of per-partition event_times.
    assert_eq!(tracker.global_watermark_event_time(), 3000);
}

#[test]
fn heartbeat_advances_lsn_without_event_time() {
    let tracker = WatermarkTracker::new();
    tracker.advance(0, 100, 5000);
    tracker.advance_lsn_only(0, 200); // Heartbeat — no new event_time.

    assert_eq!(tracker.partition_watermark(0), 200);
    // event_time stays at 5000 (heartbeats don't carry wall-clock data).
}
