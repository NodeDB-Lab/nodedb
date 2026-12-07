// SPDX-License-Identifier: BUSL-1.1

//! Wire regression tests verifying `auth.max_connections_per_user` enforcement
//! across all stateful protocols (`pgwire`, WebSocket `/v1/ws`, HTTP streaming
//! `/v1/query/stream`, RESP, Native, and ILP) and SQLSTATE `53300` alignment.

use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use nodedb_test_support::native_harness::{do_handshake, send_request};
use nodedb_types::protocol::opcodes::ResponseStatus;
use nodedb_types::protocol::text_fields::TextFields;
use nodedb_types::protocol::{AuthMethod, HelloFrame, OpCode};
use tokio_postgres::NoTls;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::{Error as WsError, http};

use crate::harness::resp_client::{Reply, RespClient};

struct CappedServer {
    http_port: u16,
    pg_port: u16,
    native_port: u16,
    resp_port: u16,
    ilp_port: u16,
    log_path: PathBuf,
    child: Option<Child>,
    _dir: tempfile::TempDir,
}

impl Drop for CappedServer {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl CappedServer {
    async fn start(max_connections_per_user: u32) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let backup_root = dir.path().join("backups");
        std::fs::create_dir_all(&backup_root).expect("create backup root");
        let backup_key = dir.path().join("backup.key");
        std::fs::write(&backup_key, [0x42u8; 32]).expect("write backup key");
        let cred_key = dir.path().join("credential.key");
        std::fs::write(&cred_key, [0x5au8; 32]).expect("write cred key");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&cred_key, std::fs::Permissions::from_mode(0o600))
                .expect("chmod credential key");
        }
        let cfg_path = dir.path().join("nodedb.toml");
        let toml = format!(
            "[auth]\n\
             mode = \"password\"\n\
             superuser_name = \"nodedb\"\n\
             min_password_length = 8\n\
             max_failed_logins = 5\n\
             lockout_duration_secs = 300\n\
             idle_timeout_secs = 0\n\
             max_connections_per_user = {max_connections_per_user}\n\
             password_expiry_days = 0\n\
             audit_retention_days = 0\n\
             \n[tuning.network]\ndrain_timeout_secs = 2\n\
             \n[backup_encryption]\nkey_path = \"{}\"\n\
             \n[backup_storage]\nlocal_root = \"{}\"\n\
             \n[credential_encryption]\nkey_path = \"{}\"\n\
             \n[egress]\nallow_http = true\nallow_hosts = [\"localhost\"]\nallow_cidrs = [\"127.0.0.0/8\", \"::1/128\"]\n",
            backup_key.display(),
            backup_root.display(),
            cred_key.display(),
        );
        std::fs::write(&cfg_path, toml).expect("write nodedb.toml");

        for _ in 0..3 {
            let http = free_port();
            let pg = free_port();
            let native = free_port();
            let sync = free_port();
            let resp = free_port();
            let ilp = free_port();
            let log_path = dir.path().join("server.log");
            let log_out = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&log_path)
                .expect("open log");
            let log_err = log_out.try_clone().expect("clone log");
            let child = Command::new(env!("CARGO_BIN_EXE_nodedb"))
                .env("NODEDB_DATA_DIR", dir.path())
                .env("NODEDB_DATA_PLANE_CORES", "1")
                .env("NODEDB_CONFIG", &cfg_path)
                .env("NODEDB_PORT_HTTP", http.to_string())
                .env("NODEDB_PORT_PGWIRE", pg.to_string())
                .env("NODEDB_PORT_NATIVE", native.to_string())
                .env("NODEDB_PORT_SYNC", sync.to_string())
                .env("NODEDB_PORT_RESP", resp.to_string())
                .env("NODEDB_PORT_ILP", ilp.to_string())
                .env("NODEDB_SUPERUSER_PASSWORD", "nodedb")
                .stdout(std::process::Stdio::from(log_out))
                .stderr(std::process::Stdio::from(log_err))
                .spawn()
                .expect("spawn nodedb");

            let mut srv = Self {
                http_port: http,
                pg_port: pg,
                native_port: native,
                resp_port: resp,
                ilp_port: ilp,
                log_path,
                child: Some(child),
                _dir: tempfile::tempdir().expect("placeholder"),
            };
            if srv.wait_ready(Duration::from_secs(60)) {
                srv._dir = dir;
                return srv;
            }
        }
        panic!("capped nodedb server failed to start");
    }

    fn wait_ready(&mut self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if let Some(child) = self.child.as_mut()
                && let Ok(Some(_)) = child.try_wait()
            {
                return false;
            }
            if probe_healthz(self.http_port) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        false
    }

    async fn shutdown(mut self) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        #[cfg(unix)]
        unsafe {
            libc::kill(child.id() as i32, libc::SIGTERM);
        }
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            if let Ok(Some(_)) = child.try_wait() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let _ = child.kill();
        let _ = child.wait();
    }

    fn read_log(&self) -> String {
        read_to_string_lossy(&self.log_path)
    }
}

fn read_to_string_lossy(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap_or_default()
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("ephemeral port")
        .local_addr()
        .expect("local_addr")
        .port()
}

fn probe_healthz(port: u16) -> bool {
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().expect("parse addr");
    let Ok(mut stream) = TcpStream::connect_timeout(&addr, Duration::from_millis(200)) else {
        return false;
    };
    let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
    if stream
        .write_all(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .is_err()
    {
        return false;
    }
    let mut buf = [0u8; 256];
    matches!(stream.read(&mut buf), Ok(n) if std::str::from_utf8(&buf[..n]).unwrap_or("").starts_with("HTTP/1.1 200"))
}

fn random_pw() -> String {
    format!("pw-{}", uuid::Uuid::new_v4())
}

async fn pg_connect(
    pg_port: u16,
    user: &str,
    password: &str,
) -> Result<(tokio_postgres::Client, tokio::task::JoinHandle<()>), tokio_postgres::Error> {
    let conn_str =
        format!("host=127.0.0.1 port={pg_port} user={user} password={password} dbname=default");
    let (client, connection) = tokio_postgres::connect(&conn_str, NoTls).await?;
    let handle = tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok((client, handle))
}

async fn assert_pgwire_rejected_53300(pg_port: u16, user: &str, password: &str, context: &str) {
    let err = match pg_connect(pg_port, user, password).await {
        Err(e) => e,
        Ok((client, handle)) => {
            let err = client
                .simple_query("SELECT 1")
                .await
                .expect_err(&format!("{context}: saturated pgwire must refuse"));
            drop(client);
            handle.abort();
            err
        }
    };
    let db_err = err
        .as_db_error()
        .unwrap_or_else(|| panic!("{context}: expected server DB error, got {err:?}"));
    assert_eq!(db_err.code().code(), "53300", "{context}: {db_err}");
    assert_eq!(db_err.severity(), "FATAL", "{context}: {db_err}");
}

async fn ws_connect_bearer(
    http_port: u16,
    token: &str,
) -> Result<
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    u16,
> {
    let mut request = format!("ws://127.0.0.1:{http_port}/v1/ws")
        .into_client_request()
        .expect("ws request");
    request.headers_mut().insert(
        http::header::AUTHORIZATION,
        http::HeaderValue::from_str(&format!("Bearer {token}")).expect("auth header"),
    );
    match tokio_tungstenite::connect_async(request).await {
        Ok((ws, _)) => Ok(ws),
        Err(WsError::Http(resp)) => Err(resp.status().as_u16()),
        Err(other) => panic!("unexpected WebSocket connect error: {other:?}"),
    }
}

async fn native_auth_status(
    port: u16,
    user: &str,
    password: &str,
) -> (ResponseStatus, Option<(String, String)>) {
    let addr = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), port);
    let (mut stream, _ack) = do_handshake(addr, &HelloFrame::current())
        .await
        .expect("handshake");
    let resp = send_request(
        &mut stream,
        1,
        OpCode::Auth,
        TextFields {
            auth: Some(AuthMethod::Password {
                username: user.to_string(),
                password: password.to_string(),
            }),
            ..Default::default()
        },
    )
    .await;
    (resp.status, resp.error.map(|e| (e.code, e.message)))
}

async fn wait_pgwire_reaccepts(pg_port: u16, user: &str, password: &str) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok((client, handle)) = pg_connect(pg_port, user, password).await
            && client.simple_query("SELECT 1").await.is_ok()
        {
            drop(client);
            handle.abort();
            return;
        }
        assert!(
            Instant::now() < deadline,
            "closing an active session did not free the user's connection slot in time"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn ws_connect_bearer_eventually(
    http_port: u16,
    token: &str,
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match ws_connect_bearer(http_port, token).await {
            Ok(ws) => return ws,
            Err(429) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(status) => panic!("expected WebSocket connect to succeed, got HTTP {status}"),
        }
    }
}

async fn resp_auth_eventually(addr: SocketAddr, user: &str, password: &str) -> RespClient {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let mut client = RespClient::connect(addr).await;
        let reply = client.cmd(&["AUTH", user, password]).await;
        if reply == Reply::Simple("OK".into()) {
            return client;
        }
        assert!(
            Instant::now() < deadline,
            "RESP AUTH did not recover within 5s: {reply:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn max_connections_per_user_enforced_across_protocols() {
    let srv = CappedServer::start(2).await;
    let alice_pw = random_pw();
    let bob_pw = random_pw();

    let (su, su_h) = pg_connect(srv.pg_port, "nodedb", "nodedb")
        .await
        .unwrap_or_else(|e| panic!("superuser connect: {e}\n{}", srv.read_log()));
    for sql in [
        "CREATE COLLECTION ucl_docs (id TEXT PRIMARY KEY) WITH (engine='document_strict')",
        &format!("CREATE USER ucl_alice PASSWORD '{alice_pw}'"),
        "GRANT ROLE readwrite TO ucl_alice",
        &format!("CREATE USER ucl_bob PASSWORD '{bob_pw}'"),
        "GRANT ROLE readwrite TO ucl_bob",
    ] {
        su.simple_query(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let key_msgs = su
        .simple_query("CREATE API KEY FOR ucl_alice")
        .await
        .expect("CREATE API KEY");
    let alice_key = key_msgs
        .iter()
        .find_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get("api_key").map(str::to_string),
            _ => None,
        })
        .expect("api_key column");
    drop(su);
    su_h.abort();

    // Case A: Hold 2 pgwire connections as `ucl_alice`.
    let (a1, h1) = pg_connect(srv.pg_port, "ucl_alice", &alice_pw)
        .await
        .expect("alice conn 1");
    let (a2, h2) = pg_connect(srv.pg_port, "ucl_alice", &alice_pw)
        .await
        .expect("alice conn 2");
    a1.simple_query("SELECT 1").await.expect("a1 query");
    a2.simple_query("SELECT 1").await.expect("a2 query");

    // 3rd connection fails with 53300 on pgwire, 429 on WS / HTTP stream, -BUSY on RESP, 53300 on Native, and error on ILP.
    assert_pgwire_rejected_53300(srv.pg_port, "ucl_alice", &alice_pw, "pgwire 3rd").await;

    let ws_status = ws_connect_bearer(srv.http_port, &alice_key)
        .await
        .expect_err("WS over cap must fail upgrade");
    assert_eq!(
        ws_status, 429,
        "WS rejection must be HTTP 429 Too Many Requests"
    );

    let stream_status = reqwest::Client::new()
        .post(format!(
            "http://127.0.0.1:{}/v1/query/stream",
            srv.http_port
        ))
        .bearer_auth(&alice_key)
        .json(&serde_json::json!({ "sql": "SELECT * FROM ucl_docs" }))
        .send()
        .await
        .expect("POST /v1/query/stream")
        .status()
        .as_u16();
    assert_eq!(stream_status, 429, "HTTP stream over cap must return 429");

    let resp_addr = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), srv.resp_port);
    let mut resp_c = RespClient::connect(resp_addr).await;
    let resp_auth = resp_c.cmd(&["AUTH", "ucl_alice", &alice_pw]).await;
    assert!(
        matches!(resp_auth, Reply::Error(_)),
        "RESP AUTH over cap must fail: {resp_auth:?}"
    );
    drop(resp_c);

    let (nat_status, nat_err) = native_auth_status(srv.native_port, "ucl_alice", &alice_pw).await;
    assert_eq!(nat_status, ResponseStatus::Error);
    assert_eq!(
        nat_err.as_ref().map(|(c, _)| c.as_str()),
        Some("53300"),
        "native over cap: {nat_err:?}"
    );

    let (ilp_status, _) = native_auth_status(srv.ilp_port, "ucl_alice", &alice_pw).await;
    assert_eq!(
        ilp_status,
        ResponseStatus::Error,
        "ILP over cap must refuse"
    );

    // Distinct user `ucl_bob` is unaffected by `ucl_alice`'s saturation.
    let (bob1, bh1) = pg_connect(srv.pg_port, "ucl_bob", &bob_pw)
        .await
        .expect("bob must connect independently");
    bob1.simple_query("SELECT 1").await.expect("bob query");
    drop(bob1);
    bh1.abort();

    // Closing both of `ucl_alice`'s pgwire connections frees her quota.
    drop(a1);
    h1.abort();
    wait_pgwire_reaccepts(srv.pg_port, "ucl_alice", &alice_pw).await;
    drop(a2);
    h2.abort();

    // Case B: Cross-protocol saturation (1 WS + 1 RESP fills alice's cap=2 and blocks pgwire).
    let ws1 = ws_connect_bearer_eventually(srv.http_port, &alice_key).await;
    let resp1 = resp_auth_eventually(resp_addr, "ucl_alice", &alice_pw).await;

    assert_pgwire_rejected_53300(
        srv.pg_port,
        "ucl_alice",
        &alice_pw,
        "pgwire blocked by WS+RESP",
    )
    .await;

    drop(resp1);
    wait_pgwire_reaccepts(srv.pg_port, "ucl_alice", &alice_pw).await;
    drop(ws1);

    srv.shutdown().await;
}
