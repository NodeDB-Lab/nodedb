// SPDX-License-Identifier: BUSL-1.1

//! `CALL` inside a transaction block. The body's writes belong to the block:
//! they commit and roll back with it.

use crate::harness::TestServer;

const ENGINES: [&str; 4] = ["document_strict", "document_schemaless", "columnar", "kv"];

/// A collection with rows 1 and 2, and a procedure that sets row 1 to 99.
async fn fixture(server: &TestServer, engine: &str) -> String {
    let table = format!("call_blk_{engine}");
    for sql in [
        format!("CREATE COLLECTION {table} (id INT PRIMARY KEY, n INT) WITH (engine='{engine}')"),
        format!("INSERT INTO {table} (id, n) VALUES (1, 30), (2, 40)"),
        format!(
            "CREATE PROCEDURE bump_{table}() AS \
             BEGIN UPDATE {table} SET n = 99 WHERE id = 1; END"
        ),
    ] {
        server.exec(&sql).await.expect(&sql);
    }
    table
}

async fn values(server: &TestServer, table: &str) -> Vec<String> {
    let sql = format!("SELECT n FROM {table} ORDER BY id");
    server.query_text(&sql).await.expect(&sql)
}

async fn run(server: &TestServer, statements: &[&str]) {
    for sql in statements {
        server.exec(sql).await.expect(sql);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rollback_discards_the_writes_of_a_called_procedure() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let table = fixture(&server, engine).await;
        run(
            &server,
            &[
                "BEGIN",
                &format!("UPDATE {table} SET n = 77 WHERE id = 2"),
                &format!("CALL bump_{table}()"),
            ],
        )
        .await;
        assert_eq!(values(&server, &table).await, ["99", "77"], "{engine}");
        run(&server, &["ROLLBACK"]).await;
        assert_eq!(values(&server, &table).await, ["30", "40"], "{engine}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commit_keeps_the_writes_of_a_called_procedure() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let table = fixture(&server, engine).await;
        run(
            &server,
            &["BEGIN", &format!("CALL bump_{table}()"), "COMMIT"],
        )
        .await;
        assert_eq!(values(&server, &table).await, ["99", "40"], "{engine}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_savepoint_rewinds_a_called_procedure() {
    let server = TestServer::start().await;
    let table = fixture(&server, "document_strict").await;
    run(
        &server,
        &[
            "BEGIN",
            &format!("UPDATE {table} SET n = 77 WHERE id = 2"),
            "SAVEPOINT before_call",
            &format!("CALL bump_{table}()"),
            "ROLLBACK TO SAVEPOINT before_call",
            "COMMIT",
        ],
    )
    .await;
    assert_eq!(values(&server, &table).await, ["30", "77"]);
}

/// The body sees the row the block wrote, so it copies the new value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_called_procedure_reads_the_writes_of_its_block() {
    let server = TestServer::start().await;
    let table = fixture(&server, "document_strict").await;
    run(
        &server,
        &[
            &format!(
                "CREATE PROCEDURE copy_n() AS BEGIN \
                 INSERT INTO {table} (id, n) SELECT id + 10, n FROM {table} WHERE id = 2; END"
            ),
            "BEGIN",
            &format!("UPDATE {table} SET n = 77 WHERE id = 2"),
            "CALL copy_n()",
            "COMMIT",
        ],
    )
    .await;
    assert_eq!(values(&server, &table).await, ["30", "77", "77"]);
}

/// The block owns the transaction, so a body cannot end it. Outside a block
/// the same body commits its own transaction.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_body_that_ends_its_transaction_is_refused_inside_a_block() {
    let server = TestServer::start().await;
    let table = fixture(&server, "document_strict").await;
    for (name, end) in [("ends_commit", "COMMIT"), ("ends_rollback", "ROLLBACK")] {
        run(
            &server,
            &[
                &format!(
                    "CREATE PROCEDURE {name}() AS BEGIN \
                     UPDATE {table} SET n = 55 WHERE id = 1; {end}; END"
                ),
                "BEGIN",
            ],
        )
        .await;
        server
            .expect_error(&format!("CALL {name}()"), "in a procedure body")
            .await;
        run(&server, &["ROLLBACK"]).await;
        assert_eq!(values(&server, &table).await, ["30", "40"], "{end}");
    }
    run(&server, &["CALL ends_commit()"]).await;
    assert_eq!(values(&server, &table).await, ["55", "40"]);
}

/// A called body joins the caller's transaction, so its writes land and roll
/// back with the caller, and only the outermost body ends the transaction.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_nested_call_joins_the_transaction_of_its_caller() {
    let server = TestServer::start().await;
    let table = fixture(&server, "document_strict").await;
    run(
        &server,
        &[
            &format!(
                "CREATE PROCEDURE inner_write() AS BEGIN \
                 UPDATE {table} SET n = n + 1 WHERE id = 1; END"
            ),
            &format!(
                "CREATE PROCEDURE outer_rolls_back() AS BEGIN \
                 UPDATE {table} SET n = 90 WHERE id = 1; CALL inner_write(); ROLLBACK; END"
            ),
            &format!(
                "CREATE PROCEDURE outer_commits() AS BEGIN \
                 UPDATE {table} SET n = 90 WHERE id = 1; CALL inner_write(); COMMIT; END"
            ),
            "CREATE PROCEDURE inner_commits() AS BEGIN COMMIT; END",
            "CREATE PROCEDURE outer_of_commit() AS BEGIN CALL inner_commits(); END",
            "CALL outer_rolls_back()",
        ],
    )
    .await;
    assert_eq!(values(&server, &table).await, ["30", "40"]);
    run(&server, &["CALL outer_commits()"]).await;
    assert_eq!(values(&server, &table).await, ["91", "40"]);
    server
        .expect_error("CALL outer_of_commit()", "in a procedure body")
        .await;
}
