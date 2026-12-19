// SPDX-License-Identifier: BUSL-1.1

use std::sync::atomic::{AtomicUsize, Ordering};

use rsa::PublicKey;
use rsa::pkcs1v15::{Signature, VerifyingKey};
use rsa::pkcs8::{EncodePrivateKey, LineEnding};
use rsa::signature::Verifier;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::*;

fn test_keypair() -> (String, PublicKey) {
    let mut rng = getrandom::SysRng;
    let priv_key = PrivateKey::new(&mut rng, 1024).expect("keygen");
    let pub_key = PublicKey::from(&priv_key);
    let pem = priv_key
        .to_pkcs8_pem(LineEnding::LF)
        .expect("encode")
        .to_string();
    (pem, pub_key)
}

#[test]
fn rs256_jwt_verifies_with_public_key() {
    let (pem, pub_key) = test_keypair();
    let jwt = build_rs256_jwt(
        &pem,
        "kid-1",
        "fcm@demo.iam.gserviceaccount.com",
        GOOGLE_OAUTH_TOKEN_URI,
        1_700_000_000,
    )
    .expect("jwt");
    let parts: Vec<&str> = jwt.split('.').collect();
    assert_eq!(parts.len(), 3);
    let signing_input = format!("{}.{}", parts[0], parts[1]);
    let sig_bytes = URL_SAFE_NO_PAD.decode(parts[2]).expect("sig b64");
    let sig = Signature::try_from(sig_bytes.as_slice()).expect("sig parse");
    let verifying_key = VerifyingKey::<Sha256>::new(pub_key);
    verifying_key
        .verify(signing_input.as_bytes(), &sig)
        .expect("signature verifies");
}

async fn spawn_mock_oauth_server(hits: Arc<AtomicUsize>) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let n = hits.fetch_add(1, Ordering::SeqCst) + 1;
            let mut buf = [0u8; 4096];
            let _ = stream.read(&mut buf).await;
            let body = format!(r#"{{"access_token":"tok-{n}","expires_in":3600}}"#);
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });
    (format!("http://{addr}/token"), handle)
}

#[tokio::test]
async fn single_flight_caches_invalidate_refreshes_and_prunes_locks() {
    let (pem, _) = test_keypair();
    let hits = Arc::new(AtomicUsize::new(0));
    let (url, server) = spawn_mock_oauth_server(Arc::clone(&hits)).await;
    let cache = Arc::new(FcmOAuthCache::with_token_endpoint(
        url,
        reqwest::Client::new(),
    ));
    let db = DatabaseId::new(1);

    let mut tasks = Vec::new();
    for _ in 0..8 {
        let c = Arc::clone(&cache);
        let p = pem.clone();
        tasks.push(tokio::spawn(async move {
            c.get_token(db, 42, &p, "kid-1", "fcm@demo.iam.gserviceaccount.com")
                .await
                .expect("token")
        }));
    }
    for t in tasks {
        let tok = t.await.expect("join");
        assert_eq!(tok.as_str(), "tok-1");
    }
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    assert!(cache.state.read().refresh_locks.is_empty());

    cache.invalidate(db, 42);
    let tok2 = cache
        .get_token(db, 42, &pem, "kid-1", "fcm@demo.iam.gserviceaccount.com")
        .await
        .expect("refresh");
    assert_eq!(tok2.as_str(), "tok-2");
    assert_eq!(hits.load(Ordering::SeqCst), 2);
    assert!(cache.state.read().refresh_locks.is_empty());
    server.abort();
}

#[tokio::test]
async fn invalidate_during_inflight_refresh_skips_caching_stale_token() {
    let (pem, _) = test_keypair();
    let hits = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let hits_srv = Arc::clone(&hits);
    let started_srv = Arc::clone(&started);
    let release_srv = Arc::clone(&release);
    let server = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let n = hits_srv.fetch_add(1, Ordering::SeqCst) + 1;
            let mut buf = [0u8; 4096];
            let _ = stream.read(&mut buf).await;
            if n == 1 {
                started_srv.notify_one();
                release_srv.notified().await;
            }
            let body = format!(r#"{{"access_token":"tok-{n}","expires_in":3600}}"#);
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });

    let cache = Arc::new(FcmOAuthCache::with_token_endpoint(
        format!("http://{addr}/token"),
        reqwest::Client::new(),
    ));
    let db = DatabaseId::new(1);
    let c = Arc::clone(&cache);
    let p = pem.clone();
    let inflight = tokio::spawn(async move {
        c.get_token(db, 42, &p, "kid-1", "fcm@demo.iam.gserviceaccount.com")
            .await
            .expect("inflight token")
    });

    started.notified().await;
    cache.invalidate(db, 42);
    release.notify_one();

    let tok1 = inflight.await.expect("join");
    assert_eq!(tok1.as_str(), "tok-1");

    // The invalidated in-flight response must not have repopulated the cache.
    let tok2 = cache
        .get_token(db, 42, &pem, "kid-1", "fcm@demo.iam.gserviceaccount.com")
        .await
        .expect("fresh token");
    assert_eq!(tok2.as_str(), "tok-2");
    assert_eq!(hits.load(Ordering::SeqCst), 2);
    assert!(cache.state.read().refresh_locks.is_empty());
    server.abort();
}

#[tokio::test]
async fn shared_fcm_client_and_strict_egress_policy_block_loopback() {
    let (pem, _) = test_keypair();
    let mut cache = FcmOAuthCache::new(Arc::new(EgressPolicy::strict())).expect("cache");
    let client_a = cache.fcm_client().expect("client a");
    let client_b = cache.fcm_client().expect("client b");
    assert!(Arc::ptr_eq(&client_a, &client_b));

    cache.token_endpoint = "https://127.0.0.1:1/token".to_string();
    let err = cache
        .get_token(
            DatabaseId::new(1),
            7,
            &pem,
            "kid-1",
            "fcm@demo.iam.gserviceaccount.com",
        )
        .await
        .expect_err("loopback refused by egress policy");
    assert!(matches!(
        err,
        PushError::Egress(crate::control::security::egress::EgressError::IpLiteral)
    ));
    assert!(cache.state.read().refresh_locks.is_empty());
}

#[tokio::test]
async fn verify_credentials_succeeds_without_caching_and_errors_on_400() {
    let (pem, _) = test_keypair();
    let hits = Arc::new(AtomicUsize::new(0));
    let (url, server) = spawn_mock_oauth_server(Arc::clone(&hits)).await;
    let cache = FcmOAuthCache::with_token_endpoint(url, reqwest::Client::new());

    cache
        .verify_credentials(&pem, "kid-1", "fcm@demo.iam.gserviceaccount.com")
        .await
        .expect("verify succeeds");
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    assert!(cache.state.read().tokens.is_empty());
    server.abort();

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let err_server = tokio::spawn(async move {
        if let Ok((mut stream, _)) = listener.accept().await {
            let mut buf = [0u8; 4096];
            let _ = stream.read(&mut buf).await;
            let body = r#"{"error":"invalid_grant"}"#;
            let resp = format!(
                "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });
    let err_cache =
        FcmOAuthCache::with_token_endpoint(format!("http://{addr}/token"), reqwest::Client::new());
    let err = err_cache
        .verify_credentials(&pem, "kid-1", "fcm@demo.iam.gserviceaccount.com")
        .await
        .expect_err("invalid_grant must fail verification");
    assert!(matches!(err, PushError::TokenExchange { .. }));
    err_server.abort();
}
