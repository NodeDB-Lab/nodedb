// SPDX-License-Identifier: BUSL-1.1

//! Regression guard for NodeDB-Lab/nodedb#448: pgwire extended-query `Parse`
//! must reject multi-statement SQL with SQLSTATE `42601` (`cannot insert
//! multiple commands into a prepared statement`) before planning or dispatching
//! any command.

use tokio_postgres::types::Type;

use crate::harness::TestServer;

fn assert_syntax_error(sql: &str, error: &tokio_postgres::Error) {
    let db = error
        .as_db_error()
        .unwrap_or_else(|| panic!("{sql}: expected server DbError, got {error}"));
    assert_eq!(db.code().code(), "42601", "{sql}: {db}");
    assert!(
        db.message()
            .contains("cannot insert multiple commands into a prepared statement"),
        "{sql}: unexpected message {}",
        db.message()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parse_rejects_multi_statement_on_materialized_sum_collection() {
    let server = TestServer::start().await;
    for (target, source) in [("uo_accounts", "uo_entries"), ("ptv_acct", "ptv_post")] {
        server
            .exec(&format!(
                "CREATE COLLECTION {target} (id TEXT PRIMARY KEY, owner TEXT) \
                 WITH (engine='document_strict')"
            ))
            .await
            .unwrap();
        server
            .exec(&format!(
                "CREATE COLLECTION {source} (id TEXT PRIMARY KEY, account_id TEXT, amount DECIMAL) \
                 WITH (engine='document_strict')"
            ))
            .await
            .unwrap();
        server
            .exec(&format!(
                "ALTER COLLECTION {target} ADD COLUMN balance DECIMAL \
                 MATERIALIZED_SUM SOURCE {source} \
                 ON {source}.account_id = {target}.id VALUE {source}.amount"
            ))
            .await
            .unwrap();
        server
            .exec(&format!(
                "INSERT INTO {target} (id, owner, balance) VALUES ('acc', 'alice', '0')"
            ))
            .await
            .unwrap();
        server
            .exec(&format!(
                "INSERT INTO {source} (id, account_id, amount) VALUES ('e0', 'acc', '10')"
            ))
            .await
            .unwrap();

        let multi_update = format!(
            "SELECT id FROM {source}; UPDATE {target} SET balance = '999' WHERE id = 'acc'"
        );
        let err = server
            .client
            .prepare(&multi_update)
            .await
            .expect_err("extended Parse must refuse multi-statement SQL");
        assert_syntax_error(&multi_update, &err);

        let multi_insert = format!(
            "SELECT id FROM {source}; \
             INSERT INTO {source} (id, account_id, amount) VALUES ('e1', 'acc', '50')"
        );
        let err = server
            .client
            .prepare(&multi_insert)
            .await
            .expect_err("extended Parse must refuse multi-statement SQL");
        assert_syntax_error(&multi_insert, &err);

        let balance = server
            .query_text(&format!("SELECT balance FROM {target} WHERE id = 'acc'"))
            .await
            .unwrap();
        assert_eq!(balance, vec!["10".to_string()], "{target} balance changed");

        let count = server
            .query_text(&format!("SELECT COUNT(*) FROM {source}"))
            .await
            .unwrap();
        assert_eq!(count, vec!["1".to_string()], "{source} rows changed");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parse_rejects_multi_statement_on_plain_collection_and_allows_trailing_semicolon() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION plain_448 (id STRING PRIMARY KEY, val INT) WITH (engine='document_strict')")
        .await
        .unwrap();
    server
        .exec("INSERT INTO plain_448 (id, val) VALUES ('a', 1)")
        .await
        .unwrap();

    let multi_update = "SELECT id FROM plain_448; UPDATE plain_448 SET val = 99 WHERE id = 'a'";
    let err = server
        .client
        .prepare(multi_update)
        .await
        .expect_err("extended Parse must refuse multi-statement SQL");
    assert_syntax_error(multi_update, &err);

    let multi_param = "SELECT id FROM plain_448 WHERE id = $1; DELETE FROM plain_448";
    let err = server
        .client
        .prepare_typed(multi_param, &[Type::TEXT])
        .await
        .expect_err("extended Parse with params must refuse multi-statement SQL");
    assert_syntax_error(multi_param, &err);

    // Single statement with a trailing semicolon remains valid in extended Parse.
    let single = server
        .client
        .prepare_typed("SELECT id FROM plain_448 WHERE id = $1;", &[Type::TEXT])
        .await
        .expect("single statement with trailing semicolon must prepare");
    let rows = server
        .client
        .query(&single, &[&"a"])
        .await
        .expect("prepared single statement must run");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, &str>("id"), "a");

    let vals = server
        .query_text("SELECT val FROM plain_448 WHERE id = 'a'")
        .await
        .unwrap();
    assert_eq!(vals, vec!["1".to_string()]);
}
