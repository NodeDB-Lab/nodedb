use std::time::{Duration, Instant};

use nodedb_cluster::AppliedIndexWatcher;

#[tokio::test]
async fn watcher_helper_returns_reached_on_past_target() {
    let w = AppliedIndexWatcher::new();
    w.bump(10);
    let deadline = Instant::now() + Duration::from_millis(1);
    assert!(w.wait_for_async(5, deadline).await.is_reached());
}
