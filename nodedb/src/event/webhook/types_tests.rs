use super::*;

#[test]
fn default_is_not_configured() {
    let cfg = WebhookConfig::default();
    assert!(!cfg.is_configured());
    assert_eq!(cfg.max_retries, 3);
    assert_eq!(cfg.timeout_secs, 5);
    assert!(cfg.headers.is_empty());
}

#[test]
fn with_url_is_configured() {
    let cfg = WebhookConfig {
        url: "https://example.com/hook".into(),
        ..Default::default()
    };
    assert!(cfg.is_configured());
}

#[test]
fn msgpack_roundtrip() {
    let cfg = WebhookConfig {
        url: "https://example.com".into(),
        max_retries: 5,
        timeout_secs: 10,
        headers: vec![("Authorization".into(), "Bearer tok".into())],
    };
    let bytes = zerompk::to_msgpack_vec(&cfg).unwrap();
    let decoded: WebhookConfig = zerompk::from_msgpack(&bytes).unwrap();
    assert_eq!(decoded.url, cfg.url);
    assert_eq!(decoded.max_retries, 5);
    assert_eq!(decoded.headers.len(), 1);
}

/// A config map without `headers` is malformed: every writer writes it.
#[test]
fn deserialize_missing_headers_is_refused() {
    #[derive(zerompk::ToMessagePack)]
    #[msgpack(map)]
    struct PartialConfig {
        url: String,
        max_retries: u32,
        timeout_secs: u64,
    }
    let partial = PartialConfig {
        url: "http://x".into(),
        max_retries: 1,
        timeout_secs: 2,
    };
    let bytes = zerompk::to_msgpack_vec(&partial).unwrap();
    assert!(zerompk::from_msgpack::<WebhookConfig>(&bytes).is_err());
}
