use super::*;

#[test]
fn backoff_exponential_with_cap() {
    assert_eq!(backoff_delay(0), Duration::from_millis(100));
    assert_eq!(backoff_delay(1), Duration::from_millis(200));
    assert_eq!(backoff_delay(2), Duration::from_millis(400));
    assert_eq!(backoff_delay(3), Duration::from_millis(800));
    assert_eq!(backoff_delay(4), Duration::from_millis(1600));
    assert_eq!(backoff_delay(5), Duration::from_millis(3200));
    assert_eq!(backoff_delay(6), Duration::from_millis(6400));
    // Capped at 10s.
    assert_eq!(backoff_delay(7), Duration::from_secs(10));
    assert_eq!(backoff_delay(10), Duration::from_secs(10));
    assert_eq!(backoff_delay(32), Duration::from_secs(10));
}

/// A webhook URL is user-supplied. One the egress policy refuses stops
/// the task before any request leaves the server.
#[tokio::test]
async fn a_url_the_egress_policy_refuses_is_never_contacted() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("webhook.wal")).expect("wal"),
    );
    let (dispatcher, _sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let (_tx, shutdown) = watch::channel(false);
    for url in [
        format!("http://127.0.0.1:{port}/hook"),
        format!("http://localhost:{port}/hook"),
        "https://169.254.169.254/latest/meta-data/".to_string(),
    ] {
        let task = spawn_delivery_task(
            Arc::clone(&state),
            crate::types::DatabaseId::DEFAULT,
            1,
            "ssrf_stream".into(),
            WebhookConfig {
                url: url.clone(),
                ..WebhookConfig::default()
            },
            shutdown.clone(),
        );
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .unwrap_or_else(|_| panic!("{url}: the task did not stop"))
            .expect("the task ends cleanly");
    }
    let accepted = tokio::time::timeout(Duration::from_millis(200), listener.accept()).await;
    assert!(accepted.is_err(), "a refused webhook reached the listener");
}

#[test]
fn webhook_group_name_format() {
    assert_eq!(webhook_group("orders_stream"), "_webhook:orders_stream");
}
