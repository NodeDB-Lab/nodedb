use super::*;

fn trust(username: &str) -> AuthMethod {
    AuthMethod::Trust {
        username: username.to_string(),
    }
}

#[test]
fn pool_config_new_sets_defaults_and_carries_identity() {
    let cfg = PoolConfig::new("127.0.0.1:6433", trust("alice"));
    assert_eq!(cfg.addr, "127.0.0.1:6433");
    assert_eq!(cfg.max_size, 10);
    assert_eq!(cfg.connect_timeout, Duration::from_secs(5));
    assert_eq!(cfg.max_auth_retries, 1);
    assert!(matches!(cfg.auth, AuthMethod::Trust { username } if username == "alice"));
}

#[test]
fn pool_creates_semaphore_and_redacts_debug() {
    let pool = Pool::new(PoolConfig {
        max_size: 5,
        ..PoolConfig::new("127.0.0.1:6433", trust("alice"))
    });
    assert_eq!(pool.semaphore.available_permits(), 5);

    let tp: Arc<dyn TokenProvider> = Arc::new(|| async { Ok("tok".into()) });
    let cfg = PoolConfig::new(
        "127.0.0.1:6433",
        AuthMethod::OidcBearer {
            token: "secret-bearer-jwt".into(),
            provider: Some("okta".into()),
        },
    )
    .with_token_provider(tp);
    let rendered = format!("{cfg:?}");
    assert!(!rendered.contains("secret-bearer-jwt"));
    assert!(rendered.contains("[REDACTED]"));
    assert!(rendered.contains("<TokenProvider>"));
    assert!(rendered.contains("okta"));
}
