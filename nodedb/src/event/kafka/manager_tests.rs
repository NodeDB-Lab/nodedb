use super::*;
use tokio::sync::Notify;

#[test]
fn manager_lifecycle() {
    let (_tx, rx) = watch::channel(false);
    let mgr = KafkaManager::new(rx);
    assert_eq!(mgr.running_count(), 0);
}

#[test]
fn start_without_startup_state_is_rejected() {
    let (_tx, rx) = watch::channel(false);
    let mgr = KafkaManager::new(rx);
    assert!(!mgr.start(
        DatabaseId::new(7),
        1,
        "test_stream",
        KafkaDeliveryConfig {
            enabled: true,
            ..KafkaDeliveryConfig::default()
        },
    ));
}

#[tokio::test]
async fn drain_blocks_later_phase_and_rejects_starts() {
    let (_tx, rx) = watch::channel(false);
    let mgr = Arc::new(KafkaManager::new(rx));
    let release = Arc::new(Notify::new());
    let held_release = Arc::clone(&release);
    mgr.state
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .tasks
        .insert(
            (DatabaseId::new(7), 1, "held".to_string()),
            tokio::spawn(async move { held_release.notified().await }),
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
    assert!(!mgr.start(
        DatabaseId::new(7),
        1,
        "later",
        KafkaDeliveryConfig {
            enabled: true,
            ..KafkaDeliveryConfig::default()
        },
    ));
    release.notify_one();
    draining.await.expect("manager drain task should complete");
}

#[test]
fn stop_nonexistent_is_noop() {
    let (_tx, rx) = watch::channel(false);
    let mgr = KafkaManager::new(rx);
    mgr.stop(DatabaseId::new(7), 1, "nonexistent");
}

#[test]
fn a_stopped_stream_leaves_no_held_config() {
    let (_tx, rx) = watch::channel(false);
    let mgr = KafkaManager::new(rx);
    let key = (DatabaseId::new(7), 1, "dropped".to_string());
    mgr.configs
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .insert(key, KafkaDeliveryConfig::default());
    mgr.stop(DatabaseId::new(7), 1, "dropped");
    assert!(
        mgr.configs
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty()
    );
}
