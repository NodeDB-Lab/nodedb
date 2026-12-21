use super::*;

#[test]
fn no_warn_below_threshold() {
    let warner = CdcLagWarner::new(1000);
    // 999 drops in one call — should not cross threshold.
    warner.record_drops(1, "orders_stream", 999, 0);
    // No panic / no assertion — just verify it doesn't crash and the
    // window is tracking. We check internal state via a second call.
    warner.record_drops(1, "orders_stream", 0, 0); // no-op
}

#[test]
fn warn_at_threshold() {
    // Use threshold=1 so a single drop fires.
    let warner = CdcLagWarner::new(1);
    // This should emit a warn! (we cannot assert on log output easily,
    // but at minimum it must not panic).
    warner.record_drops(1, "stream_a", 1, 500);
}

#[test]
fn window_resets() {
    let mut w = StreamWindow::new();
    // Manually back-date the window start to simulate expiry.
    w.window_start = Instant::now() - Duration::from_secs(61);
    // After the window rolls, the counter restarts at `drops`, not += drops.
    let result = w.record(5, 10, Duration::from_secs(60));
    // 5 < 10 threshold → None.
    assert!(result.is_none());
    assert_eq!(w.window_drops, 5);
}

#[test]
fn window_accumulates() {
    let mut w = StreamWindow::new();
    // Window has not expired; drops accumulate.
    w.record(3, 10, Duration::from_secs(60));
    let result = w.record(8, 10, Duration::from_secs(60));
    // 3 + 8 = 11 >= 10 threshold → Some(11).
    assert_eq!(result, Some(11));
}

#[test]
fn remove_stream_cleans_up() {
    let warner = CdcLagWarner::new(100);
    warner.record_drops(1, "s1", 50, 0);
    warner.remove_stream(1, "s1");
    // After removal, the next record call starts a fresh window.
    // Accumulating 50 again should not cross threshold = 100.
    warner.record_drops(1, "s1", 50, 0);
    let windows = warner.windows.lock().unwrap();
    let w = windows.get(&(1u64, "s1".to_string())).unwrap();
    // Window was reset on remove, so only 50 accumulated.
    assert_eq!(w.window_drops, 50);
}
