use super::*;
use tokio::sync::Notify;

fn held_task(release: Arc<Notify>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move { release.notified().await })
}

#[test]
fn new_manager_has_no_tasks() {
    let (_tx, rx) = watch::channel(false);
    let mgr = WebhookManager::new(rx);
    assert_eq!(mgr.active_count(), 0);
}

#[test]
fn start_without_state_is_rejected() {
    let (_tx, rx) = watch::channel(false);
    let mgr = WebhookManager::new(rx);
    assert!(!mgr.start_task(
        DatabaseId::new(7),
        1,
        "test_stream",
        super::super::types::WebhookConfig::default(),
    ));
}

#[tokio::test]
async fn drain_blocks_later_phase_and_rejects_starts() {
    let (_tx, rx) = watch::channel(false);
    let mgr = Arc::new(WebhookManager::new(rx));
    let release = Arc::new(Notify::new());
    mgr.state
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .tasks
        .insert(
            (DatabaseId::new(7), 1, "held".to_string()),
            held_task(Arc::clone(&release)),
        );

    let mut draining = {
        let mgr = Arc::clone(&mgr);
        tokio::spawn(async move { mgr.shutdown_and_join(Duration::from_secs(2)).await })
    };
    tokio::task::yield_now().await;
    assert!(
        tokio::time::timeout(Duration::from_millis(500), &mut draining)
            .await
            .is_err()
    );
    assert!(mgr.state.lock().unwrap_or_else(|p| p.into_inner()).draining);
    assert!(!mgr.start_task(
        DatabaseId::new(7),
        1,
        "later",
        super::super::types::WebhookConfig::default(),
    ));
    release.notify_one();
    draining.await.expect("manager drain task should complete");
}

#[test]
fn stop_nonexistent_task_is_noop() {
    let (_tx, rx) = watch::channel(false);
    let mgr = WebhookManager::new(rx);
    mgr.stop_task(DatabaseId::new(7), 1, "nonexistent");
    assert_eq!(mgr.active_count(), 0);
}

#[test]
fn a_stopped_stream_leaves_no_held_config() {
    let (_tx, rx) = watch::channel(false);
    let mgr = WebhookManager::new(rx);
    let key = (DatabaseId::new(7), 1, "dropped".to_string());
    mgr.configs
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .insert(key, super::super::types::WebhookConfig::default());
    mgr.stop_task(DatabaseId::new(7), 1, "dropped");
    assert!(
        mgr.configs
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty()
    );
}
