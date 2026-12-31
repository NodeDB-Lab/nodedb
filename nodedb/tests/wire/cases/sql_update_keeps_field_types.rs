// SPDX-License-Identifier: BUSL-1.1

//! An UPDATE keeps the type of every field it does not assign.
//!
//! A schemaless row holds an undeclared decimal `d` and an undeclared
//! timestamp `at`. An UPDATE of another field leaves both typed, through a
//! plain collection, a typeguarded one and one with a generated column, in
//! autocommit and inside a transaction.
//!
//! Two checks tell a typed field from its text:
//! - `d = 1.5` holds for the decimal `1.50` (and `d = '1.5'` does not match a
//!   stored decimal under strict number-vs-text semantics).
//! - `at < '2020-03-05 11:00:00'` holds for the instant 10:30. Its ISO text
//!   `2020-03-05T10:30...` orders after the literal byte by byte.

use crate::harness::TestServer;

async fn exec_all(srv: &TestServer, statements: &[String]) {
    for sql in statements {
        srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

/// The first column of every row `sql` returns.
async fn keys(srv: &TestServer, sql: &str) -> Vec<String> {
    srv.query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .map(|row| row.into_iter().next().unwrap_or_default())
        .collect()
}

/// Seed row `r1` into `collection`, run `update`, then check `d` and `at`
/// still compare and render typed. A staged write seeds the row inside a
/// transaction too.
async fn check_types_survive(srv: &TestServer, collection: &str, update: &[String]) {
    let insert = format!(
        "INSERT INTO {collection} (id, n, d, at) \
         VALUES ('r1', 1, 1.50, TIMESTAMP '2020-03-05 10:30:00')"
    );
    let seed = if update.first().is_some_and(|sql| sql == "BEGIN") {
        vec!["BEGIN".to_string(), insert, "COMMIT".to_string()]
    } else {
        vec![insert]
    };
    exec_all(srv, &seed).await;
    exec_all(srv, update).await;
    let one = vec!["r1".to_string()];
    for predicate in [
        "d = 1.5",
        "d = 1.50",
        "at < '2020-03-05 11:00:00'",
        "at > TIMESTAMP '2020-03-05 10:00:00'",
        "n = 2",
    ] {
        let sql = format!("SELECT id FROM {collection} WHERE {predicate}");
        assert_eq!(keys(srv, &sql).await, one, "{sql}");
    }
    let sql = format!("SELECT id FROM {collection} WHERE d = '1.5'");
    assert!(keys(srv, &sql).await.is_empty(), "{sql}");
    let sql = format!("SELECT d FROM {collection} WHERE id = 'r1'");
    assert_eq!(keys(srv, &sql).await, vec!["1.50".to_string()], "{sql}");
}

fn bulk_update(collection: &str) -> Vec<String> {
    vec![format!("UPDATE {collection} SET n = 2 WHERE n = 1")]
}

fn staged_update(collection: &str) -> Vec<String> {
    vec![
        "BEGIN".to_string(),
        format!("UPDATE {collection} SET n = 2 WHERE n = 1"),
        "COMMIT".to_string(),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_update_keeps_undeclared_fields_typed() {
    let srv = TestServer::start().await;
    for (collection, update) in [
        ("ukt_bulk", bulk_update("ukt_bulk")),
        ("ukt_staged", staged_update("ukt_staged")),
    ] {
        exec_all(
            &srv,
            &[format!(
                "CREATE COLLECTION {collection} WITH (engine='document_schemaless')"
            )],
        )
        .await;
        check_types_survive(&srv, collection, &update).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_typeguard_rewrite_keeps_undeclared_fields_typed() {
    let srv = TestServer::start().await;
    for (collection, update) in [
        ("ukt_guard_bulk", bulk_update("ukt_guard_bulk")),
        ("ukt_guard_staged", staged_update("ukt_guard_staged")),
    ] {
        exec_all(
            &srv,
            &[
                format!("CREATE COLLECTION {collection} WITH (engine='document_schemaless')"),
                format!("CREATE TYPEGUARD ON {collection} (n INT, tag STRING DEFAULT 'x')"),
            ],
        )
        .await;
        check_types_survive(&srv, collection, &update).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_generated_column_rewrite_keeps_undeclared_fields_typed() {
    let srv = TestServer::start().await;
    for (collection, update) in [
        ("ukt_gen_bulk", bulk_update("ukt_gen_bulk")),
        ("ukt_gen_staged", staged_update("ukt_gen_staged")),
    ] {
        exec_all(
            &srv,
            &[format!(
                "CREATE COLLECTION {collection} (id TEXT PRIMARY KEY, n INT, \
                 twice INT GENERATED ALWAYS AS (n * 2)) WITH (engine='document_schemaless')"
            )],
        )
        .await;
        check_types_survive(&srv, collection, &update).await;
        let sql = format!("SELECT twice FROM {collection} WHERE id = 'r1'");
        assert_eq!(keys(&srv, &sql).await, vec!["4".to_string()], "{sql}");
    }
}
