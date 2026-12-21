use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::*;
use crate::control::security::jwt::JwtError;
use crate::control::security::sessions::registry::SessionTokenClaims;
use crate::control::security::sessions::{AUTH_METHOD_OIDC, KillReason, SessionParams};

fn loopback_policy() -> Arc<EgressPolicy> {
    Arc::new(
        EgressPolicy::from_parts(
            true,
            &["localhost".into()],
            &["127.0.0.0/8".into(), "::1/128".into()],
        )
        .expect("valid loopback policy"),
    )
}

async fn spawn_scripted_server(
    responses: Vec<(u16, String)>,
) -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_bg = Arc::clone(&hits);
    let handle = tokio::spawn(async move {
        for (status, body) in responses {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            hits_bg.fetch_add(1, Ordering::SeqCst);
            let mut req = [0u8; 4096];
            let _ = socket.read(&mut req).await;
            let resp = format!(
                "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = socket.write_all(resp.as_bytes()).await;
        }
    });
    (
        format!("http://localhost:{port}/v1/revocations"),
        hits,
        handle,
    )
}

#[tokio::test]
async fn poller_drains_pages_preserves_cache_on_error_and_kills_live_sessions() {
    let now = utc_now();
    let exp =
        (now + chrono::Duration::minutes(15)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let rev = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let page1 = format!(
        r#"{{"as_of":"{rev}","entries":[{{"scope":{{"kind":"token","jti":"jti-1"}},"reason":"user_logout","revoked_at":"{rev}","expires_at":"{exp}"}}],"next_cursor":"c1","complete":false}}"#
    );
    let page2 = format!(
        r#"{{"as_of":"{rev}","entries":[{{"scope":{{"kind":"session","session_id":"sid-2"}},"reason":"compromised","revoked_at":"{rev}","expires_at":"{exp}"}}],"next_cursor":null,"complete":false}}"#
    );
    let (url, hits, server) =
        spawn_scripted_server(vec![(200, page1), (200, page2), (500, String::new())]).await;

    let sessions = Arc::new(SessionRegistry::new());
    let rx_jti = sessions
        .register(
            "live-1",
            &SessionParams {
                user_id: 1,
                username: "alice".into(),
                db_user: "alice".into(),
                peer_addr: "10.0.0.1:1".into(),
                protocol: "native".into(),
                auth_method: AUTH_METHOD_OIDC.into(),
                tenant_id: 1,
                credential_version: 0,
                current_database: None,
                token_expiry_ms: None,
                api_key_id: None,
                token_claims: Some(SessionTokenClaims {
                    token_jti: Some("jti-1".into()),
                    token_sid: None,
                    token_sub: "alice".into(),
                    token_iat: u64::try_from(now.timestamp()).unwrap_or(0),
                    token_provider: Some("idp".into()),
                }),
            },
        )
        .unwrap();
    let rx_sid = sessions
        .register(
            "live-2",
            &SessionParams {
                user_id: 2,
                username: "bob".into(),
                db_user: "bob".into(),
                peer_addr: "10.0.0.1:2".into(),
                protocol: "websocket".into(),
                auth_method: AUTH_METHOD_OIDC.into(),
                tenant_id: 1,
                credential_version: 0,
                current_database: None,
                token_expiry_ms: None,
                api_key_id: None,
                token_claims: Some(SessionTokenClaims {
                    token_jti: None,
                    token_sid: Some("sid-2".into()),
                    token_sub: "bob".into(),
                    token_iat: u64::try_from(now.timestamp()).unwrap_or(0),
                    token_provider: Some("idp".into()),
                }),
            },
        )
        .unwrap();

    let index = RevocationIndexHandle::new(30, false);
    let mut poller = RevocationPoller::new("idp".into(), url, 30, index.clone(), loopback_policy())
        .expect("poller builds");

    let summary = poller
        .poll_once(Some(&sessions))
        .await
        .expect("initial multi-page poll succeeds");
    assert_eq!(
        summary,
        PollSummary {
            pages: 2,
            entries: 2
        }
    );
    assert_eq!(poller.cursor(), Some("c1"));
    assert_eq!(*rx_jti.borrow(), KillReason::TokenRevoked);
    assert_eq!(*rx_sid.borrow(), KillReason::TokenRevoked);

    // Next poll hits HTTP 500 -> returns error, preserves cached entries, bumps failed_polls.
    let err = poller
        .poll_once(Some(&sessions))
        .await
        .expect_err("500 must fail");
    assert!(matches!(err, RevocationFetchError::HttpStatus(500)));
    assert_eq!(index.failed_polls(), 1);
    assert_eq!(
        index.check_active(Some("jti-1"), None, "alice", 0, utc_now()),
        Err(JwtError::Revoked)
    );
    assert_eq!(hits.load(Ordering::SeqCst), 3);
    let _ = server.await;
}

#[tokio::test]
async fn poller_caps_pagination_at_max_pages_per_poll() {
    let now = utc_now();
    let rev = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let responses: Vec<(u16, String)> = (0..(MAX_PAGES_PER_POLL + 2))
        .map(|i| {
            (
                200,
                format!(
                    r#"{{"as_of":"{rev}","entries":[],"next_cursor":"c-{i}","complete":false}}"#
                ),
            )
        })
        .collect();
    let (url, hits, _server) = spawn_scripted_server(responses).await;
    let index = RevocationIndexHandle::new(30, false);
    let mut poller = RevocationPoller::new("idp".into(), url, 30, index, loopback_policy())
        .expect("poller builds");

    let summary = poller
        .poll_once(None)
        .await
        .expect("capped poll finishes cleanly");
    assert_eq!(summary.pages, MAX_PAGES_PER_POLL);
    assert_eq!(hits.load(Ordering::SeqCst), MAX_PAGES_PER_POLL);
}
