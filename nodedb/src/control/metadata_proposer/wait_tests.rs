use std::time::Duration;

use super::*;

/// A metadata group that left this node ends the wait with its own error.
#[tokio::test]
async fn a_gone_group_ends_the_wait_with_a_typed_error() {
    let watcher = AppliedIndexWatcher::new();
    watcher.close();
    let result = await_applied(&watcher, 5, Instant::now() + Duration::from_secs(5)).await;
    assert!(
        matches!(result, Err(Error::MetadataGroupGone { log_index: 5 })),
        "{result:?}"
    );
}
