use super::*;

fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("otlp.wal")).expect("wal"),
    );
    let (dispatcher, _sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    (state, dir)
}

fn metrics_config(endpoint: &str) -> ExporterConfig {
    ExporterConfig {
        endpoint: endpoint.into(),
        export_metrics: true,
        ..ExporterConfig::default()
    }
}

#[tokio::test]
async fn a_metrics_endpoint_outside_the_egress_policy_is_refused() {
    let (state, _dir) = test_state();
    for (endpoint, expected) in [
        ("http://127.0.0.1:4318", EgressError::IpLiteral),
        ("http://otel-collector:4318", EgressError::NonHttps),
    ] {
        let refused = spawn_metrics_exporter(&state, metrics_config(endpoint));
        assert_eq!(refused.err(), Some(expected), "{endpoint}");
    }
}

#[tokio::test]
async fn an_unconfigured_exporter_never_starts() {
    let (state, _dir) = test_state();
    let off = ExporterConfig {
        endpoint: "https://otel.example".into(),
        ..ExporterConfig::default()
    };
    assert_eq!(spawn_metrics_exporter(&state, off), Ok(false));
    assert_eq!(
        spawn_metrics_exporter(&state, ExporterConfig::default()),
        Ok(false)
    );
}
