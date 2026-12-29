// SPDX-License-Identifier: BUSL-1.1

//! Wire tests ensuring `TABLESAMPLE` returns SQLSTATE 0A000 instead of reading the full table.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tablesample_is_refused() {
    let srv = TestServer::start().await;
    srv.exec("CREATE TABLE sample_src (id INT PRIMARY KEY, v INT)")
        .await
        .expect("create table");
    srv.exec("INSERT INTO sample_src VALUES (1, 10), (2, 20), (3, 30)")
        .await
        .expect("insert rows");

    for sql in [
        "SELECT * FROM sample_src TABLESAMPLE BERNOULLI (10)",
        "SELECT * FROM sample_src TABLESAMPLE SYSTEM (50)",
        "SELECT a.id FROM sample_src a TABLESAMPLE BERNOULLI (10) JOIN sample_src b ON a.id = b.id",
    ] {
        let err = srv
            .exec(sql)
            .await
            .expect_err(&format!("TABLESAMPLE must be refused: {sql}"));
        assert!(
            err.contains("SQLSTATE 0A000"),
            "expected SQLSTATE 0A000 for `{sql}`, got: {err}"
        );
    }
}
