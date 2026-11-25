// SPDX-License-Identifier: BUSL-1.1

//! Transaction-state refusals over the native protocol. Each frame carries
//! the exact SQLSTATE and the numeric code a client rebuilds its typed error
//! from:
//!   - a statement in an aborted block → `25P02`, `IN_FAILED_SQL_TRANSACTION`;
//!   - a savepoint command outside a block → `25P01`,
//!     `NO_ACTIVE_SQL_TRANSACTION`;
//!   - ROLLBACK TO or RELEASE of an unknown savepoint → `3B001`,
//!     `INVALID_SAVEPOINT_SPECIFICATION`.
//!
//! COMMIT of an aborted block rolls it back and answers success, as
//! PostgreSQL does.

use nodedb_test_support::native_harness::{do_handshake, send_sql};
use nodedb_test_support::pgwire_harness::TestServer;

use nodedb_types::error::ErrorCode;
use nodedb_types::protocol::opcodes::ResponseStatus;
use nodedb_types::protocol::{HelloFrame, NativeResponse};
use tokio::net::TcpStream;

/// A statement that fails at planning, which aborts an open block.
const FAILING_SELECT: &str = "SELECT * FROM native_txn_state_missing";

async fn native_session(srv: &TestServer) -> TcpStream {
    let addr = format!("127.0.0.1:{}", srv.native_port)
        .parse()
        .expect("native addr");
    let (stream, _ack) = do_handshake(addr, &HelloFrame::current())
        .await
        .expect("native handshake");
    stream
}

/// Check that `response` is an error frame with `sqlstate` and `code`.
fn assert_refusal(response: &NativeResponse, sqlstate: &str, code: ErrorCode) {
    assert_eq!(response.status, ResponseStatus::Error, "{response:?}");
    let error = response.error.as_ref().expect("error payload");
    assert_eq!(error.code, sqlstate, "{response:?}");
    assert_eq!(ErrorCode(error.ndb_code), code, "{response:?}");
}

/// Open a block and abort it with a failing statement.
async fn enter_failed_block(stream: &mut TcpStream, seq: &mut u64) {
    *seq += 1;
    let begin = send_sql(stream, *seq, "BEGIN").await;
    assert_eq!(begin.status, ResponseStatus::Ok, "BEGIN: {begin:?}");
    *seq += 1;
    let failing = send_sql(stream, *seq, FAILING_SELECT).await;
    assert_eq!(failing.status, ResponseStatus::Error, "{failing:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_aborted_block_refuses_statements_with_25p02() {
    let server = TestServer::start().await;
    let mut stream = native_session(&server).await;
    let mut seq = 0u64;

    enter_failed_block(&mut stream, &mut seq).await;
    for sql in ["SELECT 1", "BEGIN", "SAVEPOINT s1", "RELEASE SAVEPOINT s1"] {
        seq += 1;
        let refused = send_sql(&mut stream, seq, sql).await;
        assert_refusal(&refused, "25P02", ErrorCode::IN_FAILED_SQL_TRANSACTION);
    }

    seq += 1;
    let rollback = send_sql(&mut stream, seq, "ROLLBACK").await;
    assert_eq!(rollback.status, ResponseStatus::Ok, "{rollback:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn savepoint_commands_outside_a_block_get_25p01() {
    let server = TestServer::start().await;
    let mut stream = native_session(&server).await;

    for (seq, (sql, statement)) in [
        ("SAVEPOINT s1", "SAVEPOINT"),
        ("RELEASE SAVEPOINT s1", "RELEASE SAVEPOINT"),
        ("ROLLBACK TO SAVEPOINT s1", "ROLLBACK TO SAVEPOINT"),
    ]
    .into_iter()
    .enumerate()
    {
        let refused = send_sql(&mut stream, seq as u64 + 1, sql).await;
        assert_refusal(&refused, "25P01", ErrorCode::NO_ACTIVE_SQL_TRANSACTION);
        let message = &refused.error.as_ref().expect("error payload").message;
        assert_eq!(
            message,
            &format!("{statement} can only be used in transaction blocks")
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unknown_savepoint_gets_3b001() {
    let server = TestServer::start().await;
    let mut stream = native_session(&server).await;
    let mut seq = 1u64;

    let begin = send_sql(&mut stream, seq, "BEGIN").await;
    assert_eq!(begin.status, ResponseStatus::Ok, "{begin:?}");
    for sql in ["ROLLBACK TO SAVEPOINT nope", "RELEASE SAVEPOINT nope"] {
        seq += 1;
        let refused = send_sql(&mut stream, seq, sql).await;
        assert_refusal(
            &refused,
            "3B001",
            ErrorCode::INVALID_SAVEPOINT_SPECIFICATION,
        );
        let message = &refused.error.as_ref().expect("error payload").message;
        assert_eq!(message, "savepoint \"nope\" does not exist");
    }
    seq += 1;
    let rollback = send_sql(&mut stream, seq, "ROLLBACK").await;
    assert_eq!(rollback.status, ResponseStatus::Ok, "{rollback:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commit_of_an_aborted_block_rolls_it_back() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION native_txn_state_kv (key TEXT PRIMARY KEY, n INT) \
             WITH (engine='kv')",
        )
        .await
        .expect("create collection");
    let mut stream = native_session(&server).await;
    let mut seq = 1u64;

    let begin = send_sql(&mut stream, seq, "BEGIN").await;
    assert_eq!(begin.status, ResponseStatus::Ok, "{begin:?}");
    seq += 1;
    let insert = send_sql(
        &mut stream,
        seq,
        "INSERT INTO native_txn_state_kv (key, n) VALUES ('a', 1)",
    )
    .await;
    assert_eq!(insert.status, ResponseStatus::Ok, "{insert:?}");
    seq += 1;
    let failing = send_sql(&mut stream, seq, FAILING_SELECT).await;
    assert_eq!(failing.status, ResponseStatus::Error, "{failing:?}");

    seq += 1;
    let commit = send_sql(&mut stream, seq, "COMMIT").await;
    assert_eq!(commit.status, ResponseStatus::Ok, "{commit:?}");

    // The block ended: a savepoint outside it is refused with 25P01.
    seq += 1;
    let outside = send_sql(&mut stream, seq, "SAVEPOINT s1").await;
    assert_refusal(&outside, "25P01", ErrorCode::NO_ACTIVE_SQL_TRANSACTION);

    let rows = server
        .query_text("SELECT n FROM native_txn_state_kv WHERE key = 'a'")
        .await
        .expect("read after commit");
    assert!(
        rows.is_empty(),
        "an aborted block commits nothing: {rows:?}"
    );
}
