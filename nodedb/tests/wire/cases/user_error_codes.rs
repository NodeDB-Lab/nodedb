// SPDX-License-Identifier: BUSL-1.1

//! An error the caller causes answers its own caller error code: from a
//! graph algorithm, from a procedure body and from a trigger body.
//!
//! Mutations that turn these cells red:
//! - `ErrorCode::Internal` for an SSSP with no source answers `XX000`.
//! - One SQLSTATE for every procedure error answers `P0001` for a duplicate.
//! - A trigger wrapper that builds `Error::BadRequest` answers `42601`.
//! - No `P0` row in the status table answers HTTP 500.

use crate::harness::TestServer;

const SCHEMALESS: &str = "WITH (engine='document_schemaless')";
const STRICT: &str = "(id TEXT PRIMARY KEY, v INT) WITH (engine='document_strict')";

async fn exec(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

/// `sql` answers `state` on pgwire and `status` on HTTP.
async fn refused(server: &TestServer, sql: &str, state: &str, status: u16) {
    server.expect_error(sql, &format!("SQLSTATE {state}")).await;
    let (got, body) = server.http_query(sql).await;
    assert_eq!(got, status, "{sql}: {body}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sssp_without_a_source_is_a_caller_error() {
    let server = TestServer::start().await;
    exec(&server, "CREATE COLLECTION uec_graph").await;
    exec(
        &server,
        "INSERT INTO uec_graph { id: 'e1', _from: 'n1', _to: 'n2', _type: 'road' }",
    )
    .await;

    refused(&server, "GRAPH ALGO SSSP ON uec_graph", "42601", 400).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_raise_in_a_procedure_answers_p0001() {
    let server = TestServer::start().await;
    exec(
        &server,
        "CREATE PROCEDURE uec_raise() AS BEGIN RAISE EXCEPTION 'caller asked'; END",
    )
    .await;

    refused(&server, "CALL uec_raise()", "P0001", 400).await;
    server
        .expect_error("CALL uec_raise()", "raised exception: caller asked")
        .await;
}

/// A duplicate key inside `CALL` answers `23505` on every engine that holds a
/// primary key, as the bare INSERT does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_duplicate_key_in_a_procedure_answers_23505() {
    let server = TestServer::start().await;
    for (name, columns, key) in [
        ("uec_strict", STRICT, "id"),
        ("uec_free", SCHEMALESS, "id"),
        (
            "uec_kv",
            "(key TEXT PRIMARY KEY, v INT) WITH (engine='kv')",
            "key",
        ),
    ] {
        exec(&server, &format!("CREATE COLLECTION {name} {columns}")).await;
        let insert = format!("INSERT INTO {name} ({key}, v) VALUES ('a', 1)");
        exec(&server, &insert).await;
        exec(
            &server,
            &format!("CREATE PROCEDURE {name}_dup() AS BEGIN {insert}; END"),
        )
        .await;

        refused(&server, &insert, "23505", 409).await;
        refused(&server, &format!("CALL {name}_dup()"), "23505", 409).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_missing_collection_in_a_procedure_answers_42p01() {
    let server = TestServer::start().await;
    exec(
        &server,
        "CREATE PROCEDURE uec_missing() AS BEGIN DELETE FROM uec_gone WHERE id = 'a'; END",
    )
    .await;

    refused(&server, "CALL uec_missing()", "42P01", 404).await;
}

/// A trigger that raises answers `P0001` for INSERT, UPDATE and DELETE, in
/// both in-transaction timings, and the write does not land.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_raise_in_a_trigger_answers_p0001() {
    let server = TestServer::start().await;
    for (engine, columns) in [("strict", STRICT), ("free", SCHEMALESS)] {
        for (timing, prefix, when) in [("before", "", "BEFORE"), ("after", "SYNC ", "AFTER")] {
            let name = format!("uec_{engine}_{timing}");
            exec(&server, &format!("CREATE COLLECTION {name} {columns}")).await;
            exec(
                &server,
                &format!("INSERT INTO {name} (id, v) VALUES ('a', 1)"),
            )
            .await;
            for event in ["INSERT", "UPDATE", "DELETE"] {
                exec(
                    &server,
                    &format!(
                        "CREATE {prefix}TRIGGER {name}_{event} {when} {event} ON {name} \
                         FOR EACH ROW BEGIN RAISE EXCEPTION 'stop'; END"
                    ),
                )
                .await;
            }

            for sql in [
                format!("INSERT INTO {name} (id, v) VALUES ('b', 2)"),
                format!("UPDATE {name} SET v = 9 WHERE id = 'a'"),
                format!("DELETE FROM {name} WHERE id = 'a'"),
            ] {
                refused(&server, &sql, "P0001", 400).await;
            }
            let rows = server
                .query_rows(&format!("SELECT id, v FROM {name}"))
                .await
                .unwrap();
            assert_eq!(rows, vec![vec!["a".to_owned(), "1".to_owned()]], "{name}");
        }
    }
}

/// A statement that fails inside a trigger body keeps its own SQLSTATE behind
/// the trigger's name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_error_in_a_trigger_body_keeps_its_sqlstate() {
    let server = TestServer::start().await;
    exec(&server, &format!("CREATE COLLECTION uec_src {STRICT}")).await;
    exec(&server, &format!("CREATE COLLECTION uec_log {STRICT}")).await;
    exec(&server, "INSERT INTO uec_log (id, v) VALUES ('k', 1)").await;
    exec(
        &server,
        "CREATE SYNC TRIGGER uec_copy AFTER INSERT ON uec_src FOR EACH ROW \
         BEGIN INSERT INTO uec_log (id, v) VALUES ('k', 2); END",
    )
    .await;

    let insert = "INSERT INTO uec_src (id, v) VALUES ('a', 1)";
    refused(&server, insert, "23505", 409).await;
    server.expect_error(insert, "uec_copy").await;
}

/// A procedure whose write fires a raising trigger answers the raise.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_raise_in_a_trigger_of_a_called_write_answers_p0001() {
    let server = TestServer::start().await;
    exec(&server, &format!("CREATE COLLECTION uec_led {STRICT}")).await;
    exec(
        &server,
        "CREATE SYNC TRIGGER uec_guard AFTER INSERT ON uec_led FOR EACH ROW \
         BEGIN RAISE EXCEPTION 'refused'; END",
    )
    .await;
    exec(
        &server,
        "CREATE PROCEDURE uec_post() AS BEGIN INSERT INTO uec_led (id, v) VALUES ('a', 1); END",
    )
    .await;

    refused(&server, "CALL uec_post()", "P0001", 400).await;
}
