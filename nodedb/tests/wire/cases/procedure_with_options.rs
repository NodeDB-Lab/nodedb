// SPDX-License-Identifier: BUSL-1.1

//! The `WITH (...)` clause of `CREATE PROCEDURE`: `TIMEOUT` takes seconds or
//! a duration, and an option the server does not read is refused.
//!
//! Mutations that turn these cells red:
//! - `TIMEOUT` read as a bare number refuses `'5s'` with `42601`.
//! - A skipped unknown option stores the default 60 seconds.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_duration_timeout_is_stored_in_seconds() {
    let server = TestServer::start().await;
    for (name, value, secs) in [
        ("pwo_quoted", "'5s'", "5"),
        ("pwo_minutes", "'2m'", "120"),
        ("pwo_bare", "7", "7"),
    ] {
        server
            .exec(&format!(
                "CREATE OR REPLACE PROCEDURE {name}() \
                 WITH (TIMEOUT = {value}, MAX_ITERATIONS = 1000) \
                 BEGIN COMMIT; END"
            ))
            .await
            .unwrap_or_else(|error| panic!("TIMEOUT = {value}: {error}"));
        server
            .exec(&format!("CALL {name}()"))
            .await
            .unwrap_or_else(|error| panic!("CALL {name}: {error}"));

        let shown = server.query_named_rows("SHOW PROCEDURES").await.unwrap();
        let row = shown
            .iter()
            .find(|row| row.get("name").map(String::as_str) == Some(name))
            .unwrap_or_else(|| panic!("{name} is not listed: {shown:?}"));
        assert_eq!(
            row.get("timeout_secs").map(String::as_str),
            Some(secs),
            "{name}: {row:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_option_the_server_does_not_read_is_refused() {
    let server = TestServer::start().await;
    for (options, expected) in [
        ("MAX_ITERATION = 3", "unknown WITH option 'MAX_ITERATION'"),
        ("bogus", "WITH option 'bogus' has no value"),
        ("TIMEOUT 5", "WITH option 'TIMEOUT 5' has no value"),
        ("TIMEOUT = 0", "at least one second"),
        ("TIMEOUT = 'soon'", "invalid TIMEOUT value 'soon'"),
    ] {
        let sql = format!("CREATE PROCEDURE pwo_bad() WITH ({options}) AS BEGIN COMMIT; END");
        let error = server
            .exec(&sql)
            .await
            .expect_err("the statement must be refused");
        assert!(
            error.contains(expected) && error.contains("SQLSTATE 42601"),
            "{sql}: {error}"
        );
    }
    let shown = server.query_named_rows("SHOW PROCEDURES").await.unwrap();
    assert!(
        shown.is_empty(),
        "a refused statement registered: {shown:?}"
    );
}
