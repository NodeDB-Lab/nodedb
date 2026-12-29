// SPDX-License-Identifier: BUSL-1.1

//! Regression tests for Round 3 Track 1:
//! - `#763`: Native client sets `TCP_NODELAY` and frames length + payload in
//!   one write (100 sequential small requests complete well under 2 seconds).
//! - `#764`: `NativeTx::commit` keeps healthy sockets in the pool across
//!   retryable conflict errors instead of discarding and triggering login
//!   storms (`NDB-1023`).
//! - `#767`: `PointPutIfVersion` under explicit transactions / Calvin overlay
//!   races returns `affected: 0` (`Ok(false)`) instead of `NDB-1202`.
//! - `#760`: In a transaction, `WHERE id = X AND <other>` narrows to row `X`
//!   so an unrelated row write does not abort `COMMIT` with `40001`, while a
//!   write to row `X` still aborts `COMMIT` with `40001`.

use std::time::{Duration, Instant};

use nodedb_test_support::native_harness::{
    open_trust_session, send_request, send_request_msgpack, send_sql,
};
use nodedb_types::protocol::{AuthMethod, OpCode, ResponseStatus, TextFields};

use crate::harness::TestServer;

const PASSWORD: &str = "round3-track1-pw";

async fn second_pg_session(
    server: &TestServer,
    user: &str,
) -> (tokio_postgres::Client, tokio::task::JoinHandle<()>) {
    server
        .exec(&format!("CREATE USER {user} PASSWORD '{PASSWORD}'"))
        .await
        .expect("CREATE USER");
    server
        .exec(&format!("GRANT ROLE readwrite TO {user}"))
        .await
        .expect("GRANT ROLE");
    server
        .connect_as(user, PASSWORD)
        .await
        .expect("second pgwire connection")
}

fn sqlstate(error: &tokio_postgres::Error) -> Option<String> {
    error.as_db_error().map(|e| e.code().code().to_string())
}

#[tokio::test]
async fn native_client_100_small_requests_have_no_nagle_stall() {
    let server = TestServer::start().await;
    let mut stream = open_trust_session(server.native_port, "nodedb").await;
    stream.set_nodelay(true).expect("set nodelay");

    let start = Instant::now();
    for seq in 2u64..=101 {
        let resp = send_request(&mut stream, seq, OpCode::Ping, TextFields::default()).await;
        assert_eq!(resp.status, ResponseStatus::Ok, "ping {seq}: {resp:?}");
    }
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "100 sequential native pings took {:?} (expected no 40ms Nagle stall)",
        start.elapsed()
    );
}

#[tokio::test]
async fn native_tx_commit_conflict_reuses_connection_without_login_storm() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION r3_764 (id TEXT PRIMARY KEY, n BIGINT) WITH (engine='document_strict')")
        .await
        .expect("create collection");
    server
        .exec("INSERT INTO r3_764 (id, n) VALUES ('k', 1)")
        .await
        .expect("insert seed row");

    let mut s1 = open_trust_session(server.native_port, "nodedb").await;
    let mut s2 = open_trust_session(server.native_port, "nodedb").await;

    let begin1 = send_request(&mut s1, 2, OpCode::Begin, TextFields::default()).await;
    assert_eq!(begin1.status, ResponseStatus::Ok, "begin s1: {begin1:?}");
    let read1 = send_sql(&mut s1, 3, "SELECT n FROM r3_764 WHERE id = 'k'").await;
    assert_eq!(read1.status, ResponseStatus::Ok, "read s1: {read1:?}");

    let begin2 = send_request(&mut s2, 2, OpCode::Begin, TextFields::default()).await;
    assert_eq!(begin2.status, ResponseStatus::Ok, "begin s2: {begin2:?}");
    let upd2 = send_sql(&mut s2, 3, "UPDATE r3_764 SET n = 2 WHERE id = 'k'").await;
    assert_eq!(upd2.status, ResponseStatus::Ok, "update s2: {upd2:?}");
    let commit2 = send_request(&mut s2, 4, OpCode::Commit, TextFields::default()).await;
    assert_eq!(commit2.status, ResponseStatus::Ok, "commit s2: {commit2:?}");

    // s1 read `k` before s2 updated it; committing s1 must fail with a retryable conflict.
    let upd1 = send_sql(&mut s1, 4, "UPDATE r3_764 SET n = 3 WHERE id = 'k'").await;
    assert_eq!(upd1.status, ResponseStatus::Ok, "update s1: {upd1:?}");
    let commit1 = send_request(&mut s1, 5, OpCode::Commit, TextFields::default()).await;
    assert_eq!(
        commit1.status,
        ResponseStatus::Error,
        "conflicting commit must error: {commit1:?}"
    );
    let err = commit1.error.as_ref().expect("error payload on conflict");
    assert_eq!(err.code, "40001", "expected 40001 conflict: {err:?}");

    // The same socket must remain healthy and serve subsequent queries without re-auth.
    let after = send_sql(&mut s1, 6, "SELECT n FROM r3_764 WHERE id = 'k'").await;
    assert_eq!(
        after.status,
        ResponseStatus::Ok,
        "socket must stay reusable after conflict: {after:?}"
    );
}

#[tokio::test]
async fn document_put_if_version_race_returns_ok_false_not_ndb_1202() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION r3_767")
        .await
        .expect("create collection");
    server
        .exec("INSERT INTO r3_767 (id, status) VALUES ('doc1', 'v1')")
        .await
        .expect("insert seed document");

    let addr = format!("127.0.0.1:{}", server.native_port)
        .parse()
        .expect("native addr");
    let (mut stream, _ack) = nodedb_test_support::native_harness::do_handshake(
        addr,
        &nodedb_types::protocol::HelloFrame::current(),
    )
    .await
    .expect("handshake");

    let auth = send_request_msgpack(
        &mut stream,
        1,
        OpCode::Auth,
        TextFields {
            auth: Some(AuthMethod::Trust {
                username: "nodedb".to_string(),
            }),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(auth.status, ResponseStatus::Ok, "msgpack auth: {auth:?}");

    let mut doc = std::collections::HashMap::new();
    doc.insert("id".to_string(), nodedb_types::Value::String("doc1".into()));
    doc.insert(
        "status".to_string(),
        nodedb_types::Value::String("v2".into()),
    );
    let body = zerompk::to_msgpack_vec(&nodedb_types::Value::Object(doc)).expect("encode doc body");

    // Explicit transaction block with a deliberately stale expected_version must
    // return Ok with rows_affected == 0, never NDB-1202 (Unsupported).
    let begin = send_request_msgpack(&mut stream, 2, OpCode::Begin, TextFields::default()).await;
    assert_eq!(begin.status, ResponseStatus::Ok, "begin: {begin:?}");

    let cas = send_request_msgpack(
        &mut stream,
        3,
        OpCode::PointPutIfVersion,
        TextFields {
            collection: Some("r3_767".to_string()),
            document_id: Some("doc1".to_string()),
            data: Some(body),
            expected_version: Some(u64::MAX),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        cas.status,
        ResponseStatus::Ok,
        "stale PointPutIfVersion must return Ok(affected=0), not NDB-1202: {cas:?}"
    );
    assert_eq!(
        cas.rows_affected,
        Some(0),
        "stale PointPutIfVersion must affect 0 rows: {cas:?}"
    );

    let commit = send_request_msgpack(&mut stream, 4, OpCode::Commit, TextFields::default()).await;
    assert_eq!(commit.status, ResponseStatus::Ok, "commit: {commit:?}");
}

#[tokio::test]
async fn txn_pk_equality_with_residual_filter_does_not_conflict_with_unrelated_row() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION w_760 (id TEXT PRIMARY KEY, status TEXT) WITH (engine='document_strict')")
        .await
        .expect("create collection");
    server
        .exec("INSERT INTO w_760 (id, status) VALUES ('a', 'queued'), ('b', 'queued')")
        .await
        .expect("insert seed rows");

    let (session_a, _task_a) = second_pg_session(&server, "r3_760_a").await;
    let (session_b, _task_b) = second_pg_session(&server, "r3_760_b").await;

    // Case 1: Session A updates id = 'a' with a residual predicate; Session B
    // updates unrelated id = 'b'. Session A's COMMIT must succeed.
    session_a.simple_query("BEGIN").await.expect("a BEGIN");
    session_a
        .simple_query("UPDATE w_760 SET status = 'leased' WHERE id = 'a' AND status = 'queued'")
        .await
        .expect("a UPDATE a");
    session_b
        .simple_query("UPDATE w_760 SET status = 'leased' WHERE id = 'b'")
        .await
        .expect("b UPDATE b");
    session_a
        .simple_query("COMMIT")
        .await
        .expect("unrelated row write must not conflict with WHERE id = 'a' AND ...");

    // Case 2: Reset 'a' and verify a concurrent write to the SAME row 'a'
    // still aborts Session A's COMMIT with 40001.
    server
        .exec("UPDATE w_760 SET status = 'queued' WHERE id = 'a'")
        .await
        .expect("reset a");
    session_a.simple_query("BEGIN").await.expect("a BEGIN 2");
    session_a
        .simple_query("UPDATE w_760 SET status = 'leased' WHERE id = 'a' AND status = 'queued'")
        .await
        .expect("a UPDATE a 2");
    session_b
        .simple_query("UPDATE w_760 SET status = 'cancelled' WHERE id = 'a'")
        .await
        .expect("b UPDATE a");
    let conflict = session_a
        .simple_query("COMMIT")
        .await
        .expect_err("same-row write must still abort with 40001");
    assert_eq!(
        sqlstate(&conflict).as_deref(),
        Some("40001"),
        "expected 40001 on same-row conflict: {conflict:?}"
    );
}
