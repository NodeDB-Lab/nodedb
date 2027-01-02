// SPDX-License-Identifier: BUSL-1.1

//! End-to-end pgwire tests for `CancelRequest`, `pg_backend_pid()`, and
//! `pg_cancel_backend(pid)`.

use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio_postgres::SimpleQueryMessage;

use crate::harness::TestServer;

async fn send_cancel_request(pg_port: u16, pid: i32, secret: i32) {
    let mut stream = TcpStream::connect(("127.0.0.1", pg_port))
        .await
        .expect("connect for CancelRequest");
    let mut buf = [0u8; 16];
    buf[0..4].copy_from_slice(&16u32.to_be_bytes());
    buf[4..8].copy_from_slice(&80877102u32.to_be_bytes());
    buf[8..12].copy_from_slice(&pid.to_be_bytes());
    buf[12..16].copy_from_slice(&secret.to_be_bytes());
    stream.write_all(&buf).await.expect("write CancelRequest");
    let _ = stream.shutdown().await;
}

async fn simple_one(client: &tokio_postgres::Client, sql: &str) -> String {
    let msgs = client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("query failed: {sql}\nerr: {e:?}"));
    for msg in msgs {
        if let SimpleQueryMessage::Row(row) = msg {
            return row.get(0).unwrap_or("<NULL>").to_owned();
        }
    }
    panic!("expected 1 row for `{sql}`");
}

#[tokio::test]
async fn pg_backend_pid_and_cancel_backend_basics() {
    let server = TestServer::start().await;
    let client = &server.client;

    let pid: i32 = simple_one(client, "SELECT pg_backend_pid()")
        .await
        .parse()
        .expect("pid is i32");
    assert!(pid > 0, "expected positive backend pid, got {pid}");

    let own = simple_one(client, &format!("SELECT pg_cancel_backend({pid})")).await;
    assert_eq!(own, "t");

    let missing = simple_one(client, "SELECT pg_cancel_backend(999999)").await;
    assert_eq!(missing, "f");

    // Wrong CancelRequest secret is a no-op and keeps the connection usable.
    send_cancel_request(server.pg_port, pid, -1).await;
    assert_eq!(simple_one(client, "SELECT 1").await, "1");
}

#[tokio::test]
async fn pg_cancel_backend_rbac_denies_other_non_superuser() {
    let server = TestServer::start_password().await;
    let admin = &server.client;
    admin
        .simple_query("CREATE USER alice WITH PASSWORD 'alice-pass'")
        .await
        .expect("create alice");
    admin
        .simple_query("CREATE USER bob WITH PASSWORD 'bob-pass'")
        .await
        .expect("create bob");

    let (alice, _alice_task) = server
        .connect_as("alice", "alice-pass")
        .await
        .expect("connect alice");
    let (bob, _bob_task) = server
        .connect_as("bob", "bob-pass")
        .await
        .expect("connect bob");

    let alice_pid: i32 = simple_one(&alice, "SELECT pg_backend_pid()")
        .await
        .parse()
        .expect("alice pid");
    assert!(alice_pid > 0);

    let err = bob
        .simple_query(&format!("SELECT pg_cancel_backend({alice_pid})"))
        .await
        .expect_err("non-superuser bob must not cancel alice");
    let code = err.code().map(|c| c.code());
    assert_eq!(code, Some("42501"), "expected 42501, got {err:?}");

    // Superuser can cancel alice's session.
    let ok = simple_one(admin, &format!("SELECT pg_cancel_backend({alice_pid})")).await;
    assert_eq!(ok, "t");
}
