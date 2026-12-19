use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use nodedb_types::protocol::{
    CAP_MSGPACK, CAP_STREAMING, FRAME_HEADER_LEN, HelloAckFrame, HelloFrame, Limits, NativeRequest,
    NativeResponse, OpCode, RequestFields,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Mutex as TokioMutex;

use super::*;
use crate::native::token_provider::TokenProvider;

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

fn make_jwt(exp: u64) -> String {
    let hdr = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256"}"#);
    let payload = URL_SAFE_NO_PAD.encode(format!(r#"{{"sub":"u1","exp":{exp}}}"#).as_bytes());
    format!("{hdr}.{payload}.sig")
}

#[tokio::test]
async fn idle_expired_jwt_dropped_before_ping() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr").to_string();
    let ping_calls = Arc::new(AtomicUsize::new(0));
    let auth_calls = Arc::new(AtomicUsize::new(0));
    let ping_srv = Arc::clone(&ping_calls);
    let auth_srv = Arc::clone(&auth_calls);

    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let p = Arc::clone(&ping_srv);
            let a = Arc::clone(&auth_srv);
            tokio::spawn(async move {
                let mut hello = [0u8; HelloFrame::WIRE_SIZE];
                if sock.read_exact(&mut hello).await.is_err() {
                    return;
                }
                let ack = HelloAckFrame {
                    proto_version: 1,
                    capabilities: CAP_STREAMING | CAP_MSGPACK,
                    server_version: "NodeDB/mock".into(),
                    limits: Limits::default(),
                };
                if sock.write_all(&ack.encode()).await.is_err() || sock.flush().await.is_err() {
                    return;
                }
                loop {
                    let mut len_buf = [0u8; FRAME_HEADER_LEN];
                    if sock.read_exact(&mut len_buf).await.is_err() {
                        return;
                    }
                    let len = u32::from_be_bytes(len_buf) as usize;
                    let mut payload = vec![0u8; len];
                    if sock.read_exact(&mut payload).await.is_err() {
                        return;
                    }
                    let Ok(req) = zerompk::from_msgpack::<NativeRequest>(&payload) else {
                        return;
                    };
                    match req.op {
                        OpCode::Ping => {
                            p.fetch_add(1, Ordering::SeqCst);
                        }
                        OpCode::Auth => {
                            a.fetch_add(1, Ordering::SeqCst);
                        }
                        _ => {}
                    }
                    let resp = NativeResponse::ok(req.seq);
                    let bytes = zerompk::to_msgpack_vec(&resp).expect("encode resp");
                    let hdr = (bytes.len() as u32).to_be_bytes();
                    if sock.write_all(&hdr).await.is_err()
                        || sock.write_all(&bytes).await.is_err()
                        || sock.flush().await.is_err()
                    {
                        return;
                    }
                }
            });
        }
    });

    let valid_jwt = make_jwt(4_000_000_000);
    let refresh_calls = Arc::new(AtomicUsize::new(0));
    let refresh_ref = Arc::clone(&refresh_calls);
    let valid_ref = valid_jwt.clone();
    let tp: Arc<dyn TokenProvider> = Arc::new(move || {
        refresh_ref.fetch_add(1, Ordering::SeqCst);
        let tok = valid_ref.clone();
        async move { Ok(tok) }
    });

    let pool = Pool::new(
        PoolConfig::new(
            addr.clone(),
            AuthMethod::OidcBearer {
                token: String::new(),
                provider: None,
            },
        )
        .with_token_provider(tp),
    );

    // Seed an idle connection carrying an already-expired JWT exp.
    let stale_conn = NativeConnection::connect(&addr).await.expect("connect");
    pool.inner.idle.lock().unwrap().push_back(IdleConn {
        conn: stale_conn,
        auth_gen: 0,
        token_exp: Some(1),
    });

    let acquired = pool.acquire().await.expect("acquire refreshed conn");
    assert_eq!(acquired.auth_gen(), 1);
    assert_eq!(acquired.token_exp, Some(4_000_000_000));
    assert_eq!(ping_calls.load(Ordering::SeqCst), 0);
    assert_eq!(auth_calls.load(Ordering::SeqCst), 1);
    assert_eq!(refresh_calls.load(Ordering::SeqCst), 1);
}

struct TwoStepProvider {
    initial: String,
    refreshed: String,
    refresh_calls: AtomicUsize,
}

#[async_trait]
impl TokenProvider for TwoStepProvider {
    async fn token(&self) -> NodeDbResult<String> {
        Ok(self.initial.clone())
    }
    async fn refresh_token(&self) -> NodeDbResult<String> {
        self.refresh_calls.fetch_add(1, Ordering::SeqCst);
        Ok(self.refreshed.clone())
    }
}

#[tokio::test]
async fn proactive_jwt_exp_refreshes_before_connect() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr").to_string();
    let auth_calls = Arc::new(AtomicUsize::new(0));
    let auth_srv = Arc::clone(&auth_calls);
    let seen_token = Arc::new(TokioMutex::new(String::new()));
    let seen_srv = Arc::clone(&seen_token);

    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let a = Arc::clone(&auth_srv);
            let s = Arc::clone(&seen_srv);
            tokio::spawn(async move {
                let mut hello = [0u8; HelloFrame::WIRE_SIZE];
                if sock.read_exact(&mut hello).await.is_err() {
                    return;
                }
                let ack = HelloAckFrame {
                    proto_version: 1,
                    capabilities: CAP_STREAMING | CAP_MSGPACK,
                    server_version: "NodeDB/mock".into(),
                    limits: Limits::default(),
                };
                if sock.write_all(&ack.encode()).await.is_err() || sock.flush().await.is_err() {
                    return;
                }
                loop {
                    let mut len_buf = [0u8; FRAME_HEADER_LEN];
                    if sock.read_exact(&mut len_buf).await.is_err() {
                        return;
                    }
                    let len = u32::from_be_bytes(len_buf) as usize;
                    let mut payload = vec![0u8; len];
                    if sock.read_exact(&mut payload).await.is_err() {
                        return;
                    }
                    let Ok(req) = zerompk::from_msgpack::<NativeRequest>(&payload) else {
                        return;
                    };
                    if req.op == OpCode::Auth {
                        a.fetch_add(1, Ordering::SeqCst);
                        if let RequestFields::Text(f) = req.fields
                            && let Some(AuthMethod::OidcBearer { token, .. }) = f.auth
                        {
                            *s.lock().await = token;
                        }
                    }
                    let resp = NativeResponse::ok(req.seq);
                    let bytes = zerompk::to_msgpack_vec(&resp).expect("encode resp");
                    let hdr = (bytes.len() as u32).to_be_bytes();
                    if sock.write_all(&hdr).await.is_err()
                        || sock.write_all(&bytes).await.is_err()
                        || sock.flush().await.is_err()
                    {
                        return;
                    }
                }
            });
        }
    });

    let expired_jwt = make_jwt(1);
    let valid_jwt = make_jwt(4_000_000_000);
    let provider = Arc::new(TwoStepProvider {
        initial: expired_jwt,
        refreshed: valid_jwt.clone(),
        refresh_calls: AtomicUsize::new(0),
    });
    let pool = Pool::new(
        PoolConfig::new(
            addr,
            AuthMethod::OidcBearer {
                token: String::new(),
                provider: None,
            },
        )
        .with_token_provider(Arc::clone(&provider) as Arc<dyn TokenProvider>),
    );

    let acquired = pool.acquire().await.expect("acquire must succeed");
    assert_eq!(acquired.auth_gen(), 1);
    assert_eq!(provider.refresh_calls.load(Ordering::SeqCst), 1);
    assert_eq!(auth_calls.load(Ordering::SeqCst), 1);
    assert_eq!(*seen_token.lock().await, valid_jwt);
}

#[tokio::test]
async fn token_expiry_leeway_refreshes_soon_to_expire_token_before_connect() {
    let default_cfg = PoolConfig::new(
        "127.0.0.1:1",
        AuthMethod::OidcBearer {
            token: String::new(),
            provider: None,
        },
    );
    assert_eq!(default_cfg.token_expiry_leeway_secs, 30);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr").to_string();
    let seen_tokens = Arc::new(TokioMutex::new(Vec::<String>::new()));
    let seen_srv = Arc::clone(&seen_tokens);
    let accepts = Arc::new(AtomicUsize::new(0));
    let accepts_srv = Arc::clone(&accepts);

    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            accepts_srv.fetch_add(1, Ordering::SeqCst);
            let s = Arc::clone(&seen_srv);
            tokio::spawn(async move {
                let mut hello = [0u8; HelloFrame::WIRE_SIZE];
                if sock.read_exact(&mut hello).await.is_err() {
                    return;
                }
                let ack = HelloAckFrame {
                    proto_version: 1,
                    capabilities: CAP_STREAMING | CAP_MSGPACK,
                    server_version: "NodeDB/mock".into(),
                    limits: Limits::default(),
                };
                if sock.write_all(&ack.encode()).await.is_err() || sock.flush().await.is_err() {
                    return;
                }
                loop {
                    let mut len_buf = [0u8; FRAME_HEADER_LEN];
                    if sock.read_exact(&mut len_buf).await.is_err() {
                        return;
                    }
                    let len = u32::from_be_bytes(len_buf) as usize;
                    let mut payload = vec![0u8; len];
                    if sock.read_exact(&mut payload).await.is_err() {
                        return;
                    }
                    let Ok(req) = zerompk::from_msgpack::<NativeRequest>(&payload) else {
                        return;
                    };
                    if req.op == OpCode::Auth
                        && let RequestFields::Text(f) = req.fields
                        && let Some(AuthMethod::OidcBearer { token, .. }) = f.auth
                    {
                        s.lock().await.push(token);
                    }
                    let resp = NativeResponse::ok(req.seq);
                    let bytes = zerompk::to_msgpack_vec(&resp).expect("encode resp");
                    let hdr = (bytes.len() as u32).to_be_bytes();
                    if sock.write_all(&hdr).await.is_err()
                        || sock.write_all(&bytes).await.is_err()
                        || sock.flush().await.is_err()
                    {
                        return;
                    }
                }
            });
        }
    });

    // Expires in 20s -> inside the 60s leeway, so pool must refresh before connect.
    let soon_jwt = make_jwt(now_unix_secs() + 20);
    let fresh_jwt = make_jwt(now_unix_secs() + 3_600);
    let provider = Arc::new(TwoStepProvider {
        initial: soon_jwt,
        refreshed: fresh_jwt.clone(),
        refresh_calls: AtomicUsize::new(0),
    });
    let pool = Pool::new(
        PoolConfig::new(
            addr,
            AuthMethod::OidcBearer {
                token: String::new(),
                provider: None,
            },
        )
        .token_expiry_leeway_secs(60)
        .with_token_provider(Arc::clone(&provider) as Arc<dyn TokenProvider>),
    );

    let acquired = pool.acquire().await.expect("acquire must succeed");
    assert_eq!(acquired.auth_gen(), 1);
    assert_eq!(provider.refresh_calls.load(Ordering::SeqCst), 1);
    assert_eq!(*seen_tokens.lock().await, vec![fresh_jwt.clone()]);
    drop(acquired);

    // Force the idle connection's token_exp into the leeway window: next acquire
    // should re-authenticate in place on the same TCP connection.
    {
        let mut idle = pool.inner.idle.lock().expect("idle lock");
        if let Some(entry) = idle.front_mut() {
            entry.token_exp = Some(now_unix_secs() + 10);
        }
    }
    let reauthed = pool.acquire().await.expect("in-place reauth must succeed");
    assert_eq!(reauthed.auth_gen(), 2);
    assert_eq!(accepts.load(Ordering::SeqCst), 1);
    assert_eq!(provider.refresh_calls.load(Ordering::SeqCst), 2);
    assert_eq!(seen_tokens.lock().await.len(), 2);
}
