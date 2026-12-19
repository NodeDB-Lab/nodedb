// SPDX-License-Identifier: BUSL-1.1

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};

use sonic_rs::JsonValueTrait;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::*;
use crate::control::security::egress::EgressError;
use crate::control::security::egress::resolver::tests::table;
use crate::event::push::fcm_validate::{
    FcmTarget, MAX_FCM_PAYLOAD_BYTES, MAX_TOPIC_LEN, MAX_TTL_SECS, PushPriority,
    build_fcm_v1_payload_bytes,
};

fn sample_req(target: FcmTarget) -> FcmSendRequest {
    FcmSendRequest {
        target,
        title: "Order shipped".to_string(),
        body: "Package #42 is on the way".to_string(),
        data: BTreeMap::new(),
        image_url: None,
        click_action: None,
        ttl_secs: None,
        priority: PushPriority::High,
        collapse_key: None,
    }
}

#[test]
fn maps_priority_and_https_click_action_across_platforms() {
    let mut req = sample_req(FcmTarget::Token("tok_abc123".to_string()));
    req.priority = PushPriority::High;
    req.click_action = Some("https://app.example.com/orders/42".to_string());
    req.image_url = Some("https://cdn.example.com/box.png".to_string());
    req.collapse_key = Some("order-42".to_string());
    req.data.insert("order_id".to_string(), "42".to_string());

    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs();
    let bytes = build_fcm_v1_payload_bytes(&req).expect("payload");
    let val: sonic_rs::Value = sonic_rs::from_slice(&bytes).expect("json");
    let msg = &val["message"];
    assert_eq!(msg["token"].as_str(), Some("tok_abc123"));
    assert_eq!(msg["android"]["priority"].as_str(), Some("HIGH"));
    assert_eq!(msg["android"]["ttl"].as_str(), Some("86400s"));
    assert_eq!(
        msg["android"]["notification"]["click_action"].as_str(),
        Some("https://app.example.com/orders/42")
    );
    assert_eq!(msg["apns"]["headers"]["apns-priority"].as_str(), Some("10"));
    let apns_exp: u64 = msg["apns"]["headers"]["apns-expiration"]
        .as_str()
        .expect("apns-expiration string")
        .parse()
        .expect("apns-expiration unix secs");
    assert!(
        apns_exp >= now_secs.saturating_add(86_400),
        "expected absolute Unix epoch >= now + 86400, got {apns_exp}"
    );
    assert_eq!(
        msg["apns"]["headers"]["apns-collapse-id"].as_str(),
        Some("order-42")
    );
    assert_eq!(
        msg["webpush"]["fcm_options"]["link"].as_str(),
        Some("https://app.example.com/orders/42")
    );
    assert_eq!(
        msg["data"]["click_action"].as_str(),
        Some("https://app.example.com/orders/42")
    );
    assert_eq!(msg["data"]["order_id"].as_str(), Some("42"));

    req.priority = PushPriority::Normal;
    let bytes = build_fcm_v1_payload_bytes(&req).expect("normal payload");
    let val: sonic_rs::Value = sonic_rs::from_slice(&bytes).expect("json");
    assert_eq!(
        val["message"]["android"]["priority"].as_str(),
        Some("NORMAL")
    );
    assert_eq!(
        val["message"]["apns"]["headers"]["apns-priority"].as_str(),
        Some("5")
    );
}

#[test]
fn allows_plain_app_click_action_without_webpush_link_and_preserves_existing_data_key() {
    let mut req = sample_req(FcmTarget::Token("tok_abc123".to_string()));
    req.click_action = Some("OPEN_ORDER".to_string());
    req.data
        .insert("click_action".to_string(), "CUSTOM_DATA_ACTION".to_string());
    let bytes = build_fcm_v1_payload_bytes(&req).expect("payload");
    let val: sonic_rs::Value = sonic_rs::from_slice(&bytes).expect("json");
    let msg = &val["message"];
    assert_eq!(
        msg["android"]["notification"]["click_action"].as_str(),
        Some("OPEN_ORDER")
    );
    assert!(msg["webpush"].get("fcm_options").is_none());
    assert_eq!(
        msg["data"]["click_action"].as_str(),
        Some("CUSTOM_DATA_ACTION")
    );
}

#[test]
fn rejects_reserved_data_keys() {
    for key in ["from", "notification", "message_type", "google.a", "gcm.x"] {
        let mut req = sample_req(FcmTarget::Token("tok_abc123".to_string()));
        req.data.insert(key.to_string(), "v".to_string());
        let err = build_fcm_v1_payload_bytes(&req).expect_err("reserved key");
        assert!(matches!(err, PushError::InvalidPayload { .. }));
    }
}

#[test]
fn rejects_invalid_topics_and_tokens() {
    for bad_topic in ["", "bad topic", "foo/bar", "a$b"] {
        let req = sample_req(FcmTarget::Topic(bad_topic.to_string()));
        assert!(matches!(
            build_fcm_v1_payload_bytes(&req),
            Err(PushError::InvalidPayload { .. })
        ));
    }
    let too_long = sample_req(FcmTarget::Topic("a".repeat(MAX_TOPIC_LEN + 1)));
    assert!(matches!(
        build_fcm_v1_payload_bytes(&too_long),
        Err(PushError::InvalidPayload { .. })
    ));

    let ok_topic = sample_req(FcmTarget::Topic("news_2026-12.v1~a%20".to_string()));
    assert!(build_fcm_v1_payload_bytes(&ok_topic).is_ok());

    for bad_tok in ["", "   "] {
        let req = sample_req(FcmTarget::Token(bad_tok.to_string()));
        assert!(matches!(
            build_fcm_v1_payload_bytes(&req),
            Err(PushError::InvalidPayload { .. })
        ));
    }
}

#[test]
fn rejects_ttl_overflow_bad_urls_and_payload_over_4kb() {
    let mut ttl = sample_req(FcmTarget::Token("tok_abc123".to_string()));
    ttl.ttl_secs = Some(MAX_TTL_SECS + 1);
    assert!(matches!(
        build_fcm_v1_payload_bytes(&ttl),
        Err(PushError::InvalidPayload { .. })
    ));

    for bad in [
        "http://example.com/a.png",
        "javascript:alert(1)",
        "data:text/plain,hi",
        "https://",
    ] {
        let mut img = sample_req(FcmTarget::Token("tok_abc123".to_string()));
        img.image_url = Some(bad.to_string());
        assert!(matches!(
            build_fcm_v1_payload_bytes(&img),
            Err(PushError::InvalidPayload { .. })
        ));

        let mut act = sample_req(FcmTarget::Token("tok_abc123".to_string()));
        act.click_action = Some(bad.to_string());
        assert!(matches!(
            build_fcm_v1_payload_bytes(&act),
            Err(PushError::InvalidPayload { .. })
        ));
    }

    let mut huge = sample_req(FcmTarget::Token("tok_abc123".to_string()));
    huge.body = "x".repeat(MAX_FCM_PAYLOAD_BYTES);
    assert!(matches!(
        build_fcm_v1_payload_bytes(&huge),
        Err(PushError::InvalidPayload { .. })
    ));
}

#[test]
fn debug_redacts_fcm_token() {
    let dbg = format!("{:?}", FcmTarget::Token("secret-token-value".to_string()));
    assert!(!dbg.contains("secret-token-value"));
    assert!(dbg.contains("redacted"));
}

async fn spawn_mock_fcm(
    status_line: &'static str,
    extra_headers: &'static str,
    body: &'static str,
) -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_srv = Arc::clone(&hits);
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            hits_srv.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 8192];
            let _ = stream.read(&mut buf).await;
            let resp = format!(
                "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\n{extra_headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });
    (format!("http://{addr}"), hits, handle)
}

#[tokio::test]
async fn classifies_all_fcm_status_codes() {
    let token_req = sample_req(FcmTarget::Token("tok-1".to_string()));
    let topic_req = sample_req(FcmTarget::Topic("news".to_string()));

    // 200 OK
    let (url, _, srv) =
        spawn_mock_fcm("200 OK", "", r#"{"name":"projects/demo/messages/0:12345"}"#).await;
    let client = FcmClient::with_base_url(reqwest::Client::new(), url);
    assert_eq!(
        client.send("demo", "bearer", &token_req).await.expect("ok"),
        DeliveryOutcome::Sent {
            message_id: "projects/demo/messages/0:12345".to_string(),
        }
    );
    srv.abort();

    // 404 UNREGISTERED on token -> InvalidToken; on topic -> PermanentPayloadError
    let body_404 = r#"{"error":{"code":404,"status":"NOT_FOUND","message":"not registered","details":[{"@type":"type.googleapis.com/google.firebase.fcm.v1.FcmError","errorCode":"UNREGISTERED"}]}}"#;
    let (url, _, srv) = spawn_mock_fcm("404 Not Found", "", body_404).await;
    let client = FcmClient::with_base_url(reqwest::Client::new(), url);
    assert_eq!(
        client
            .send("demo", "bearer", &token_req)
            .await
            .expect("404"),
        DeliveryOutcome::InvalidToken {
            error_code: "UNREGISTERED".to_string(),
        }
    );
    assert!(matches!(
        client
            .send("demo", "bearer", &topic_req)
            .await
            .expect("404 topic"),
        DeliveryOutcome::PermanentPayloadError { .. }
    ));
    srv.abort();

    // 400 INVALID_ARGUMENT with fieldViolations message.token -> InvalidToken (token target only)
    let body_400_tok = r#"{"error":{"code":400,"status":"INVALID_ARGUMENT","message":"bad token","details":[{"@type":"type.googleapis.com/google.firebase.fcm.v1.FcmError","errorCode":"INVALID_ARGUMENT"},{"@type":"type.googleapis.com/google.rpc.BadRequest","fieldViolations":[{"field":"message.token","description":"invalid"}]}]}}"#;
    let (url, _, srv) = spawn_mock_fcm("400 Bad Request", "", body_400_tok).await;
    let client = FcmClient::with_base_url(reqwest::Client::new(), url);
    assert_eq!(
        client
            .send("demo", "bearer", &token_req)
            .await
            .expect("400 tok"),
        DeliveryOutcome::InvalidToken {
            error_code: "INVALID_ARGUMENT".to_string(),
        }
    );
    assert!(matches!(
        client
            .send("demo", "bearer", &topic_req)
            .await
            .expect("400 topic"),
        DeliveryOutcome::PermanentPayloadError { .. }
    ));
    srv.abort();

    // 400 INVALID_ARGUMENT for payload field -> PermanentPayloadError (NOT InvalidToken)
    let body_400_payload = r#"{"error":{"code":400,"status":"INVALID_ARGUMENT","message":"ttl invalid","details":[{"@type":"type.googleapis.com/google.firebase.fcm.v1.FcmError","errorCode":"INVALID_ARGUMENT"},{"@type":"type.googleapis.com/google.rpc.BadRequest","fieldViolations":[{"field":"message.android.ttl","description":"bad ttl"}]}]}}"#;
    let (url, _, srv) = spawn_mock_fcm("400 Bad Request", "", body_400_payload).await;
    let client = FcmClient::with_base_url(reqwest::Client::new(), url);
    assert_eq!(
        client
            .send("demo", "bearer", &token_req)
            .await
            .expect("400 payload"),
        DeliveryOutcome::PermanentPayloadError {
            error_code: "INVALID_ARGUMENT".to_string(),
            detail: "ttl invalid".to_string(),
        }
    );
    srv.abort();

    // 401 -> AuthExpired
    let (url, _, srv) = spawn_mock_fcm(
        "401 Unauthorized",
        "",
        r#"{"error":{"status":"UNAUTHENTICATED"}}"#,
    )
    .await;
    let client = FcmClient::with_base_url(reqwest::Client::new(), url);
    assert_eq!(
        client
            .send("demo", "bearer", &token_req)
            .await
            .expect("401"),
        DeliveryOutcome::AuthExpired
    );
    srv.abort();

    // 403 -> PermanentConfigError
    let body_403 = r#"{"error":{"code":403,"status":"PERMISSION_DENIED","details":[{"@type":"type.googleapis.com/google.firebase.fcm.v1.FcmError","errorCode":"SENDER_ID_MISMATCH"}]}}"#;
    let (url, _, srv) = spawn_mock_fcm("403 Forbidden", "", body_403).await;
    let client = FcmClient::with_base_url(reqwest::Client::new(), url);
    assert_eq!(
        client
            .send("demo", "bearer", &token_req)
            .await
            .expect("403"),
        DeliveryOutcome::PermanentConfigError {
            error_code: "SENDER_ID_MISMATCH".to_string(),
        }
    );
    srv.abort();

    // 429 with Retry-After: 42 -> Retryable { retry_after: Some(42s) }
    let body_429 = r#"{"error":{"code":429,"status":"RESOURCE_EXHAUSTED","details":[{"@type":"type.googleapis.com/google.firebase.fcm.v1.FcmError","errorCode":"QUOTA_EXCEEDED"}]}}"#;
    let (url, _, srv) =
        spawn_mock_fcm("429 Too Many Requests", "Retry-After: 42\r\n", body_429).await;
    let client = FcmClient::with_base_url(reqwest::Client::new(), url);
    assert_eq!(
        client
            .send("demo", "bearer", &token_req)
            .await
            .expect("429"),
        DeliveryOutcome::Retryable {
            retry_after: Some(Duration::from_secs(42)),
            error_code: "QUOTA_EXCEEDED".to_string(),
        }
    );
    srv.abort();

    // 503 -> Retryable { retry_after: None }
    let body_503 = r#"{"error":{"code":503,"status":"UNAVAILABLE"}}"#;
    let (url, _, srv) = spawn_mock_fcm("503 Service Unavailable", "", body_503).await;
    let client = FcmClient::with_base_url(reqwest::Client::new(), url);
    assert_eq!(
        client
            .send("demo", "bearer", &token_req)
            .await
            .expect("503"),
        DeliveryOutcome::Retryable {
            retry_after: None,
            error_code: "UNAVAILABLE".to_string(),
        }
    );
    srv.abort();
}

#[tokio::test]
async fn strict_egress_policy_rejects_loopback_and_private_dns_before_connect() {
    let (url, hits, srv) = spawn_mock_fcm("200 OK", "", r#"{"name":"never"}"#).await;
    let mut client = FcmClient::new(Arc::new(EgressPolicy::strict())).expect("client");
    client.base_url = url.clone();
    let req = sample_req(FcmTarget::Token("tok-1".to_string()));

    let err = client
        .send("demo", "bearer", &req)
        .await
        .expect_err("http loopback refused");
    assert!(matches!(err, PushError::Egress(EgressError::IpLiteral)));
    assert_eq!(hits.load(Ordering::SeqCst), 0);

    client.base_url = url.replace("http://", "https://");
    let err = client
        .send("demo", "bearer", &req)
        .await
        .expect_err("https loopback refused");
    assert!(matches!(err, PushError::Egress(EgressError::IpLiteral)));
    assert_eq!(hits.load(Ordering::SeqCst), 0);

    // DNS name resolving to loopback must surface as EgressError::PrivateAddress, not Retryable.
    let policy = Arc::new(EgressPolicy::strict());
    let http = egress_client(
        Arc::clone(&policy),
        table(&[("rebind.test", "127.0.0.1")]),
        FCM_CLIENT_OPTIONS,
    )
    .expect("client");
    let dns_client = FcmClient {
        http,
        base_url: "https://rebind.test".to_string(),
        policy: Some(policy),
    };
    let err = dns_client
        .send("demo", "bearer", &req)
        .await
        .expect_err("dns loopback refused");
    assert!(matches!(
        err,
        PushError::Egress(EgressError::PrivateAddress)
    ));
    assert_eq!(hits.load(Ordering::SeqCst), 0);
    srv.abort();
}

#[test]
fn rejects_protocol_relative_click_action_and_trims_token() {
    let mut req = sample_req(FcmTarget::Token("  tok-trimmed  ".to_string()));
    let bytes = build_fcm_v1_payload_bytes(&req).expect("trimmed token accepted");
    let val: sonic_rs::Value = sonic_rs::from_slice(&bytes).expect("json");
    assert_eq!(val["message"]["token"].as_str(), Some("tok-trimmed"));

    req.click_action = Some("//evil.example.com/phish".to_string());
    let err = build_fcm_v1_payload_bytes(&req).expect_err("protocol-relative rejected");
    assert!(matches!(err, PushError::InvalidPayload { .. }));
}

#[test]
fn parse_retry_after_supports_seconds_and_imf_fixdate() {
    assert_eq!(
        parse_retry_after_value("42", 1_000),
        Some(Duration::from_secs(42))
    );
    // Sun, 06 Nov 1994 08:49:37 GMT == Unix 784_111_777.
    assert_eq!(
        parse_retry_after_value("Sun, 06 Nov 1994 08:49:37 GMT", 784_111_700),
        Some(Duration::from_secs(77))
    );
    assert_eq!(
        parse_retry_after_value("Sun, 06 Nov 1994 08:49:37 GMT", 784_112_000),
        Some(Duration::ZERO)
    );
    assert_eq!(
        parse_retry_after_value("Sun, 32 Nov 1994 08:49:37 GMT", 0),
        None
    );
    assert_eq!(parse_retry_after_value("not-a-date", 0), None);
}
