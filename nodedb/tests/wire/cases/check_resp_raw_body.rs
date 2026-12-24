// SPDX-License-Identifier: BUSL-1.1

//! A RESP `SET` stores a bare value. Its type and its `CHECK` are judged
//! under the collection's one value column, the name a `SELECT` shows.

use crate::harness::TestServer;
use crate::harness::resp_client::Reply;

fn ok() -> Reply {
    Reply::Simple("OK".into())
}

async fn exec(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("run {sql}: {e}"));
}

async fn stored(server: &TestServer) -> Vec<String> {
    let mut rows: Vec<String> = server
        .query_rows("SELECT key, qty FROM bare")
        .await
        .expect("read bare")
        .into_iter()
        .map(|row| row.join("="))
        .collect();
    rows.sort();
    rows
}

/// Wrong value: `+OK` and a stored `-4` or `abc`. Mutation that turns it red:
/// name the raw body `value` before the column type and the `CHECK`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bare_value_is_judged_under_its_column() {
    let server = TestServer::start().await;
    exec(
        &server,
        "CREATE COLLECTION bare (key TEXT PRIMARY KEY, qty INT) WITH (engine='kv')",
    )
    .await;
    exec(
        &server,
        "ALTER COLLECTION bare ADD CONSTRAINT positive_qty CHECK (NEW.qty >= 1)",
    )
    .await;
    let mut resp = server.resp_session("bare_user", "bare").await;

    assert_eq!(resp.cmd(&["SET", "a", "5"]).await, ok());
    for refused in [
        vec!["SET", "neg", "-4"],
        vec!["SET", "txt", "abc"],
        vec!["SET", "nx", "-5", "NX"],
        vec!["SET", "a", "-6", "XX"],
        vec!["MSET", "m1", "3", "m2", "-7"],
        vec!["GETSET", "a", "-8"],
        vec!["DECRBY", "a", "9"],
    ] {
        let reply = resp.cmd(&refused).await;
        assert!(reply.is_error(), "{refused:?} answered {reply:?}");
        assert_eq!(stored(&server).await, ["a=5"], "after {refused:?}");
    }
    assert_eq!(resp.cmd(&["SET", "b", "7", "NX"]).await, ok());
    assert_eq!(
        resp.cmd(&["GET", "b"]).await,
        Reply::Bulk(Some("7".into())),
        "the stored bytes stay bare"
    );

    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path(dir).await;
    assert_eq!(stored(&server).await, ["a=5", "b=7"]);
}

/// Wrong value: `+OK` for `9`, which `allowed` does not hold. Mutation that
/// turns it red: send a RESP write of a checked collection with no
/// transaction, or compare the text `5` with the number `5`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bare_value_is_judged_by_a_subquery_check() {
    let server = TestServer::start().await;
    exec(
        &server,
        "CREATE COLLECTION allowed (id TEXT PRIMARY KEY, q INT)",
    )
    .await;
    exec(
        &server,
        "INSERT INTO allowed (id, q) VALUES ('1', 5), ('2', 6)",
    )
    .await;
    exec(
        &server,
        "CREATE COLLECTION bare (key TEXT PRIMARY KEY, qty INT) WITH (engine='kv')",
    )
    .await;
    exec(
        &server,
        "ALTER COLLECTION bare ADD CONSTRAINT known_qty \
         CHECK (NEW.qty IN (SELECT q FROM allowed))",
    )
    .await;
    let mut resp = server.resp_session("sub_user", "bare").await;

    assert_eq!(resp.cmd(&["SET", "a", "5"]).await, ok());
    assert!(resp.cmd(&["SET", "b", "9"]).await.is_error());
    assert!(resp.cmd(&["INCRBY", "a", "4"]).await.is_error());
    assert_eq!(resp.cmd(&["INCR", "a"]).await, Reply::Integer(6));
    assert_eq!(stored(&server).await, ["a=6"]);
}

/// Wrong value: `+OK`, and a row with a `value` field no column declares.
/// Mutation that turns it red: store a raw body no column names.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bare_value_needs_one_value_column() {
    let server = TestServer::start().await;
    exec(
        &server,
        "CREATE COLLECTION wide (key TEXT PRIMARY KEY, qty INT, note TEXT) WITH (engine='kv')",
    )
    .await;
    let mut resp = server.resp_session("wide_user", "wide").await;
    for refused in [
        vec!["SET", "a", "5"],
        vec!["SET", "a", "5", "NX"],
        vec!["MSET", "a", "5"],
    ] {
        let reply = resp.cmd(&refused).await;
        assert!(
            matches!(&reply, Reply::Error(text) if text.contains("names no column")),
            "{refused:?} answered {reply:?}"
        );
    }
    let rows = server
        .query_text("SELECT key FROM wide")
        .await
        .expect("read wide");
    assert!(rows.is_empty(), "{rows:?}");
}

/// Wrong value: `+OK` and a stored `abc` in an `INT` column that carries no
/// `CHECK`. Mutation that turns it red: type a raw body by a field named
/// `value` and not by the value column.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bare_value_keeps_its_column_type_without_a_check() {
    let server = TestServer::start().await;
    exec(
        &server,
        "CREATE COLLECTION typed (key TEXT PRIMARY KEY, qty INT) WITH (engine='kv')",
    )
    .await;
    let mut resp = server.resp_session("typed_user", "typed").await;
    for refused in [
        vec!["SET", "a", "abc"],
        vec!["MSET", "b", "abc"],
        vec!["GETSET", "c", "abc"],
    ] {
        let reply = resp.cmd(&refused).await;
        assert!(matches!(reply, Reply::Error(_)), "{refused:?}: {reply:?}");
    }
    assert_eq!(resp.cmd(&["SET", "d", "5"]).await, ok());
    let rows = server
        .query_text("SELECT key FROM typed")
        .await
        .expect("read typed");
    assert_eq!(rows, vec!["d".to_string()]);
}
