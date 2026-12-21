// AWS KMS tests use a mock HTTP server since the real SDK requires credentials.
// We verify the happy path and auth error path by intercepting the AWS
// endpoint via an HTTP mock that speaks the KMS JSON protocol shape.

use super::*;
use axum::{Router, routing::post};
use base64::Engine as _;

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt as _;

fn spawn_mock_kms(port: u16, auth_ok: bool) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let app = Router::new().route(
            "/",
            post(
                move |headers: axum::http::HeaderMap, _body: axum::body::Bytes| async move {
                    // Check for X-Amz-Target to distinguish Decrypt vs Encrypt.
                    let target = headers
                        .get("X-Amz-Target")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_owned();

                    if !auth_ok {
                        return (
                            axum::http::StatusCode::BAD_REQUEST,
                            axum::Json(serde_json::json!({
                                "__type": "AccessDeniedException",
                                "message": "Access denied"
                            })),
                        );
                    }

                    if target.contains("Decrypt") {
                        let plaintext_b64 =
                            base64::engine::general_purpose::STANDARD.encode([0x42u8; 32]);
                        (
                            axum::http::StatusCode::OK,
                            axum::Json(serde_json::json!({
                                "KeyId": "arn:aws:kms:us-east-1:123:key/fake",
                                "Plaintext": plaintext_b64,
                            })),
                        )
                    } else {
                        // Encrypt response.
                        let ct_b64 = base64::engine::general_purpose::STANDARD.encode([0xABu8; 64]);
                        (
                            axum::http::StatusCode::OK,
                            axum::Json(serde_json::json!({
                                "KeyId": "arn:aws:kms:us-east-1:123:key/fake",
                                "CiphertextBlob": ct_b64,
                            })),
                        )
                    }
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind(format!("127.0.0.1:{port}"))
            .await
            .unwrap();
        axum::serve(listener, app).await.unwrap();
    })
}

async fn make_provider_with_endpoint(port: u16, ciphertext_blob_path: PathBuf) -> AwsKmsProvider {
    // Override the KMS endpoint to point at the mock.
    let endpoint = format!("http://127.0.0.1:{port}");
    let config = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_sdk_kms::config::Region::new("us-east-1"))
        .endpoint_url(&endpoint)
        // Provide dummy credentials so the SDK doesn't fail credential resolution.
        .credentials_provider(aws_sdk_kms::config::Credentials::new(
            "AKID", "SECRET", None, None, "test",
        ))
        .load()
        .await;
    let client = KmsClient::new(&config);
    AwsKmsProvider {
        key_id: "arn:aws:kms:us-east-1:123:key/fake".into(),
        ciphertext_blob_path,
        client,
    }
}

/// Create a file with secure Unix permissions (0o600).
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
async fn kms_decrypt_happy_path() {
    let port = 18301u16;
    let _srv = spawn_mock_kms(port, true);
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let dir = tempfile::tempdir().unwrap();
    let blob_path = dir.path().join("ct.bin");
    write_secure(&blob_path, &[0xFFu8; 64]);

    let provider = make_provider_with_endpoint(port, blob_path).await;
    let key = provider.unwrap_key().await.unwrap();
    assert_eq!(*key, [0x42u8; 32]);
}

#[tokio::test]
#[cfg(unix)]
async fn kms_auth_error_path() {
    let port = 18302u16;
    let _srv = spawn_mock_kms(port, false);
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let dir = tempfile::tempdir().unwrap();
    let blob_path = dir.path().join("ct.bin");
    write_secure(&blob_path, &[0xFFu8; 64]);

    let provider = make_provider_with_endpoint(port, blob_path).await;
    let err = provider.unwrap_key().await.unwrap_err();
    let detail = format!("{err:?}");
    assert!(
        detail.contains("KMS") || detail.contains("Access") || detail.contains("decrypt"),
        "expected KMS error, got: {detail}"
    );
}

#[tokio::test]
#[cfg(unix)]
async fn kms_insecure_ciphertext_blob_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let blob_path = dir.path().join("ct.bin");

    use std::io::Write as _;
    // Insecure permissions (0o644).
    let mut f = std::fs::File::create(&blob_path).unwrap();
    f.write_all(&[0xFFu8; 64]).unwrap();
    drop(f);
    std::fs::set_permissions(&blob_path, std::fs::Permissions::from_mode(0o644)).unwrap();

    // Use a dummy port — the check fires before any network call.
    let provider = make_provider_with_endpoint(19999, blob_path).await;
    let err = provider.unwrap_key().await.unwrap_err();
    let detail = format!("{err:?}");
    assert!(
        detail.contains("insecure") || detail.contains("644"),
        "expected insecure-permissions error, got: {detail}"
    );
}
