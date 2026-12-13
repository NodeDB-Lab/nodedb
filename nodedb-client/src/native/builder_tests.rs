use super::*;

#[test]
fn resolve_auth_with_username_carries_it_into_trust() {
    let resolved = resolve_auth_source(Some("alice".to_string()), None, None, None, None, None)
        .expect("username given");
    assert!(resolved.token_provider.is_none());
    match resolved.method {
        AuthMethod::Trust { username } => assert_eq!(username, "alice"),
        other => panic!("expected AuthMethod::Trust, got {other:?}"),
    }
}

#[test]
fn resolve_auth_with_username_and_password_carries_it_into_password() {
    let resolved = resolve_auth_source(
        Some("bob".into()),
        Some("secret".into()),
        None,
        None,
        None,
        None,
    )
    .expect("username given");
    assert!(resolved.token_provider.is_none());
    assert!(matches!(
        resolved.method,
        AuthMethod::Password { username, password } if username == "bob" && password == "secret"
    ));
}

#[test]
fn resolve_auth_with_api_key_succeeds_without_username() {
    let resolved = resolve_auth_source(None, None, Some("token-123".into()), None, None, None)
        .expect("api_key given");
    assert!(resolved.token_provider.is_none());
    assert!(matches!(resolved.method, AuthMethod::ApiKey { token } if token == "token-123"));
}

#[test]
fn resolve_auth_with_bearer_token_and_oidc_provider() {
    let resolved = resolve_auth_source(
        None,
        None,
        None,
        Some("jwt-abc".into()),
        Some("okta".into()),
        None,
    )
    .expect("bearer_token given");
    assert!(resolved.token_provider.is_none());
    assert!(matches!(
        resolved.method,
        AuthMethod::OidcBearer { token, provider }
            if token == "jwt-abc" && provider.as_deref() == Some("okta")
    ));
}

#[tokio::test]
async fn resolve_auth_with_token_provider_and_oidc_provider() {
    let tp: Arc<dyn TokenProvider> = Arc::new(|| async { Ok("dyn-jwt".into()) });
    let resolved = resolve_auth_source(None, None, None, None, Some("keycloak".into()), Some(tp))
        .expect("token_provider given");
    assert!(matches!(
        resolved.method,
        AuthMethod::OidcBearer { token, provider }
            if token.is_empty() && provider.as_deref() == Some("keycloak")
    ));
    assert_eq!(
        resolved
            .token_provider
            .expect("provider")
            .token()
            .await
            .unwrap(),
        "dyn-jwt"
    );
}

#[test]
fn resolve_auth_with_no_identity_errors() {
    // Regression lock: no username, no api_key — must fail, never
    // silently authenticate as some default identity.
    let err = resolve_auth_source(None, None, None, None, None, None)
        .map(|_| ())
        .expect_err("must reject a missing identity");
    assert!(err.message().contains("authentication identity"));
}

#[test]
fn resolve_auth_with_password_but_no_username_errors() {
    let err = resolve_auth_source(None, Some("secret".to_string()), None, None, None, None)
        .map(|_| ())
        .expect_err("must reject password auth without a username");
    assert!(err.message().contains("authentication identity"));
}

#[test]
fn resolve_auth_with_oidc_provider_only_errors() {
    let err = resolve_auth_source(None, None, None, None, Some("okta".to_string()), None)
        .map(|_| ())
        .expect_err("must reject oidc_provider without token or provider");
    assert!(err.message().contains("authentication identity"));
}

#[test]
fn resolve_auth_rejects_conflicting_sources() {
    let tp: Arc<dyn TokenProvider> = Arc::new(|| async { Ok("tok".to_string()) });

    type AuthCase<'a> = (
        Option<&'a str>,
        Option<&'a str>,
        Option<&'a str>,
        Option<&'a str>,
        Option<&'a str>,
    );
    let cases: [AuthCase<'_>; 6] = [
        (Some("alice"), None, Some("k"), None, None),
        (Some("alice"), None, None, Some("b"), None),
        (None, Some("pw"), Some("k"), None, None),
        (None, None, Some("k"), Some("b"), None),
        (Some("alice"), None, None, None, Some("okta")),
        (None, None, Some("k"), None, Some("okta")),
    ];
    for (u, p, k, b, o) in cases {
        let err = resolve_auth_source(
            u.map(str::to_string),
            p.map(str::to_string),
            k.map(str::to_string),
            b.map(str::to_string),
            o.map(str::to_string),
            None,
        )
        .map(|_| ())
        .expect_err("conflicting auth sources must error");
        assert!(err.message().contains("conflicting"));
    }

    let err = resolve_auth_source(
        None,
        None,
        None,
        Some("b".into()),
        None,
        Some(Arc::clone(&tp)),
    )
    .map(|_| ())
    .expect_err("bearer_token + token_provider must conflict");
    assert!(err.message().contains("conflicting"));

    let err = resolve_auth_source(Some("alice".to_string()), None, None, None, None, Some(tp))
        .map(|_| ())
        .expect_err("username + token_provider must conflict");
    assert!(err.message().contains("conflicting"));
}

#[test]
fn builder_bearer_token_and_token_provider_fn_build() {
    assert!(
        ConnectionBuilder::new("127.0.0.1:6433")
            .bearer_token("jwt-1")
            .oidc_provider("google")
            .build()
            .is_ok()
    );
    assert!(
        ConnectionBuilder::new("127.0.0.1:6433")
            .token_provider_fn(|| async { Ok("jwt-2".to_string()) })
            .build()
            .is_ok()
    );
}

fn test_pw(label: &str) -> String {
    std::env::var("NODEDB_TEST_PW")
        .unwrap_or_else(|_| format!("test-{label}-{}", std::process::id()))
}

#[test]
fn builder_debug_redacts_secrets() {
    let pw = test_pw("pw");
    let builder = ConnectionBuilder::new("127.0.0.1:6433")
        .username("alice")
        .password(&pw)
        .api_key("super-secret-key")
        .bearer_token("super-secret-jwt")
        .oidc_provider("okta")
        .token_provider_fn(|| async { Ok("dyn".to_string()) });
    let rendered = format!("{builder:?}");
    assert!(!rendered.contains(&pw));
    assert!(!rendered.contains("super-secret-key"));
    assert!(!rendered.contains("super-secret-jwt"));
    assert!(rendered.contains("[REDACTED]"));
    assert!(rendered.contains("<TokenProvider>"));
    assert!(rendered.contains("alice"));
    assert!(rendered.contains("okta"));
}

#[test]
fn builder_valid_and_invalid_identities() {
    assert!(
        ConnectionBuilder::new("127.0.0.1:6433")
            .username("alice")
            .build()
            .is_ok()
    );
    assert!(
        ConnectionBuilder::new("127.0.0.1:6433")
            .api_key("token-123")
            .build()
            .is_ok()
    );
    assert!(
        ConnectionBuilder::new("127.0.0.1:6433")
            .username("alice")
            .database("analytics")
            .build()
            .is_ok()
    );
    assert!(
        ConnectionBuilder::new("127.0.0.1:6433")
            .username("bob")
            .password(test_pw("bob"))
            .database("prod")
            .build()
            .is_ok()
    );
    let err = ConnectionBuilder::new("127.0.0.1:6433")
        .build()
        .map(|_| ())
        .expect_err("build() must reject a missing identity");
    assert!(err.message().contains("authentication identity"));
    let err_pw = ConnectionBuilder::new("127.0.0.1:6433")
        .password(test_pw("orphan"))
        .build()
        .map(|_| ())
        .expect_err("build() must reject password auth without a username");
    assert!(err_pw.message().contains("authentication identity"));
}
