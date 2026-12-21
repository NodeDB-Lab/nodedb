use super::*;

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt as _;

/// Minimal mock HTTP server using `axum`.
///
/// The mock responds to:
///   POST /v1/transit/decrypt/mykey  → 200 with plaintext
///   POST /v1/transit/decrypt/badkey → 403
fn spawn_mock_vault(port: u16) -> tokio::task::JoinHandle<()> {
    use axum::{Router, routing::post};

    tokio::spawn(async move {
        let app = Router::new()
            .route(
                "/v1/transit/decrypt/mykey",
                post(|| async {
                    // 32 bytes of 0x42 base64-encoded.
                    let plaintext = base64::engine::general_purpose::STANDARD.encode([0x42u8; 32]);
                    axum::Json(serde_json::json!({
                        "data": { "plaintext": plaintext }
                    }))
                }),
            )
            .route(
                "/v1/transit/decrypt/badkey",
                post(|| async {
                    (
                        axum::http::StatusCode::FORBIDDEN,
                        axum::Json(serde_json::json!({
                            "errors": ["permission denied"]
                        })),
                    )
                }),
            )
            .route(
                "/v1/transit/rewrap/mykey",
                post(|| async {
                    axum::Json(serde_json::json!({
                        "data": { "ciphertext": "vault:v1:newwrapped==" }
                    }))
                }),
            );

        let listener = tokio::net::TcpListener::bind(format!("127.0.0.1:{port}"))
            .await
            .unwrap();
        axum::serve(listener, app).await.unwrap();
    })
}

/// Remote sources whose `[egress]` policy admits plaintext
/// `http://localhost` resolving to loopback, as an operator allow-lists a
/// private Vault.
fn loopback() -> RemoteSources {
    RemoteSources::new(std::sync::Arc::new(
        crate::control::security::egress::EgressPolicy::from_parts(
            true,
            &["localhost".to_string()],
            &["127.0.0.0/8".to_string(), "::1/128".to_string()],
        )
        .expect("valid policy"),
    ))
    .expect("remote sources")
}

/// A Vault address outside the `[egress]` policy is refused before any
/// request: an IP literal always, and a host off the allow-list.
#[test]
fn a_vault_addr_outside_the_egress_policy_is_refused() {
    let strict = RemoteSources::new(std::sync::Arc::new(
        crate::control::security::egress::EgressPolicy::strict(),
    ))
    .expect("remote sources");
    for (addr, sources) in [
        ("http://127.0.0.1:8200", loopback()),
        ("http://vault.internal:8200", strict),
    ] {
        let refused = VaultKeyProvider::new(
            addr.into(),
            "token".into(),
            "mykey".into(),
            "transit".into(),
            "blob".into(),
            &sources,
        );
        let detail = refused.err().map(|e| e.to_string()).unwrap_or_default();
        assert!(detail.contains("[egress]"), "{addr}: {detail}");
    }
}

/// Write a file with secure Unix permissions (0o600) for use in tests.
#[cfg(unix)]
fn write_secure(path: &std::path::Path, content: &[u8]) {
    use std::io::Write as _;
    let mut f = std::fs::File::create(path).unwrap();
    f.write_all(content).unwrap();
    drop(f);
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
}

#[tokio::test]
#[cfg(unix)]
async fn vault_unwrap_happy_path() {
    let port = 18201u16;
    let _srv = spawn_mock_vault(port);
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let dir = tempfile::tempdir().unwrap();
    let token_path = dir.path().join("token");
    let blob_path = dir.path().join("blob");
    write_secure(&token_path, b"fake-token");
    write_secure(&blob_path, b"vault:v1:someciphertext==");

    let provider = VaultKeyProvider::new(
        format!("http://localhost:{port}"),
        token_path,
        "mykey".into(),
        "transit".into(),
        blob_path,
        &loopback(),
    )
    .expect("an allow-listed Vault");

    let key = provider.unwrap_key().await.unwrap();
    assert_eq!(*key, [0x42u8; 32]);
}

#[tokio::test]
#[cfg(unix)]
async fn vault_auth_error_path() {
    let port = 18202u16;
    let _srv = spawn_mock_vault(port);
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let dir = tempfile::tempdir().unwrap();
    let token_path = dir.path().join("token");
    let blob_path = dir.path().join("blob");
    write_secure(&token_path, b"bad-token");
    write_secure(&blob_path, b"vault:v1:cipher==");

    let provider = VaultKeyProvider::new(
        format!("http://localhost:{port}"),
        token_path,
        "badkey".into(),
        "transit".into(),
        blob_path,
        &loopback(),
    )
    .expect("an allow-listed Vault");

    let err = provider.unwrap_key().await.unwrap_err();
    let detail = format!("{err:?}");
    assert!(
        detail.contains("403") || detail.contains("permission"),
        "expected auth error, got: {detail}"
    );
}

#[tokio::test]
#[cfg(unix)]
async fn vault_rotate_updates_blob() {
    let port = 18203u16;
    let _srv = spawn_mock_vault(port);
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let dir = tempfile::tempdir().unwrap();
    let token_path = dir.path().join("token");
    let blob_path = dir.path().join("blob");
    write_secure(&token_path, b"fake-token");
    write_secure(&blob_path, b"vault:v1:original==");

    let provider = VaultKeyProvider::new(
        format!("http://localhost:{port}"),
        token_path,
        "mykey".into(),
        "transit".into(),
        blob_path.clone(),
        &loopback(),
    )
    .expect("an allow-listed Vault");

    let key = provider.rotate().await.unwrap();
    assert_eq!(*key, [0x42u8; 32]);

    // Blob on disk should have been updated to the new ciphertext.
    let new_blob = std::fs::read_to_string(&blob_path).unwrap();
    assert_eq!(new_blob.trim(), "vault:v1:newwrapped==");
}

#[tokio::test]
#[cfg(unix)]
async fn vault_insecure_token_file_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let token_path = dir.path().join("token");
    let blob_path = dir.path().join("blob");

    use std::io::Write as _;
    // Token file with insecure permissions (0o644).
    let mut f = std::fs::File::create(&token_path).unwrap();
    f.write_all(b"some-token").unwrap();
    drop(f);
    std::fs::set_permissions(&token_path, std::fs::Permissions::from_mode(0o644)).unwrap();
    write_secure(&blob_path, b"vault:v1:cipher==");

    let provider = VaultKeyProvider::new(
        "http://localhost:1".into(), // unreachable — error before HTTP
        token_path,
        "mykey".into(),
        "transit".into(),
        blob_path,
        &loopback(),
    )
    .expect("an allow-listed Vault");

    let err = provider.unwrap_key().await.unwrap_err();
    let detail = format!("{err:?}");
    assert!(
        detail.contains("insecure") || detail.contains("644"),
        "expected insecure-permissions error on token file, got: {detail}"
    );
}
