// SPDX-License-Identifier: BUSL-1.1

//! A period lock on an integer period column. A stored row names its period
//! by the same key an inserted row does, so an open period admits every write
//! shape and a closed one refuses every write shape.

use super::period_lock::is_period_refusal;
use crate::harness::TestServer;

async fn exec(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("run {sql}: {e}"));
}

async fn an_integer_period_admits_then_refuses(engine: &str, prefix: &str) {
    let server = TestServer::start().await;
    let periods = format!("{prefix}_periods");
    let entries = format!("{prefix}_entries");
    for sql in [
        format!(
            "CREATE COLLECTION {periods} (period_key INT PRIMARY KEY, status TEXT) \
             WITH (engine='{engine}')"
        ),
        format!(
            "CREATE COLLECTION {entries} (id TEXT PRIMARY KEY, fiscal_period INT, amount INT) \
             WITH (engine='{engine}')"
        ),
        format!(
            "ALTER COLLECTION {entries} ADD PERIOD LOCK ON fiscal_period \
             REFERENCES {periods}(period_key) STATUS status \
             ALLOW WRITE WHEN status IN ('OPEN')"
        ),
        format!("INSERT INTO {periods} (period_key, status) VALUES (202601, 'OPEN')"),
        format!("INSERT INTO {periods} (period_key, status) VALUES (202602, 'OPEN')"),
        // Every write shape runs in an open period.
        format!("INSERT INTO {entries} (id, fiscal_period, amount) VALUES ('e1', 202601, 1)"),
        format!("INSERT INTO {entries} (id, fiscal_period, amount) VALUES ('e2', 202601, 2)"),
        format!("INSERT INTO {entries} (id, fiscal_period, amount) VALUES ('e3', 202601, 3)"),
        format!("UPDATE {entries} SET amount = 10 WHERE id = 'e1'"),
        format!("UPDATE {entries} SET fiscal_period = 202602 WHERE id = 'e1'"),
        format!("UPDATE {entries} SET amount = 20 WHERE amount = 2"),
        format!("DELETE FROM {entries} WHERE id = 'e3'"),
    ] {
        exec(&server, &sql).await;
    }

    exec(
        &server,
        &format!("UPDATE {periods} SET status = 'CLOSED' WHERE period_key = 202601"),
    )
    .await;
    for sql in [
        format!("INSERT INTO {entries} (id, fiscal_period, amount) VALUES ('e4', 202601, 4)"),
        format!("UPDATE {entries} SET amount = 21 WHERE id = 'e2'"),
        format!("UPDATE {entries} SET amount = 22 WHERE amount = 20"),
        format!("UPDATE {entries} SET fiscal_period = 202601 WHERE id = 'e1'"),
        format!("DELETE FROM {entries} WHERE id = 'e2'"),
    ] {
        match server.exec(&sql).await {
            Ok(_) => panic!("{sql}: a closed period admitted the write"),
            Err(message) => assert!(
                is_period_refusal(&message),
                "{sql}: the refusal must name the period lock: {message}"
            ),
        }
    }
    let rows = server
        .query_rows(&format!(
            "SELECT id, fiscal_period, amount FROM {entries} ORDER BY id"
        ))
        .await
        .expect("read the entries");
    assert_eq!(rows, [["e1", "202602", "10"], ["e2", "202601", "20"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_schemaless_integer_period_admits_then_refuses() {
    an_integer_period_admits_then_refuses("document_schemaless", "pl_ik_sl").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_strict_integer_period_admits_then_refuses() {
    an_integer_period_admits_then_refuses("document_strict", "pl_ik_st").await;
}
