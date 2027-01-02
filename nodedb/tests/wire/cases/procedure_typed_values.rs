// SPDX-License-Identifier: BUSL-1.1

//! A typed value keeps its type in a procedure: as an argument of CALL, in a
//! variable, and in an expression of the body.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_procedure_keeps_the_type_of_arguments_and_variables() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION px (id INT PRIMARY KEY, d DURATION, ts TIMESTAMP) \
         WITH (engine='document_strict')",
        "CREATE PROCEDURE arg(a INT, b DURATION) AS BEGIN \
         INSERT INTO px (id, d) VALUES (a, b + INTERVAL '1 second'); END",
        "CREATE PROCEDURE var(a INT) AS BEGIN \
         DECLARE v DURATION := INTERVAL '1 hour'; \
         DECLARE w TIMESTAMP := TIMESTAMP '2024-01-01 00:00:00' + INTERVAL '1 day'; \
         INSERT INTO px (id, d, ts) VALUES (a, v, w); END",
        "CALL arg(1, INTERVAL '00:00:01.5')",
        "CALL var(2)",
    ] {
        server.exec(sql).await.expect(sql);
    }
    assert_eq!(
        server
            .query_rows("SELECT id, d FROM px ORDER BY id")
            .await
            .expect("durations"),
        [["1", "00:00:02.5"], ["2", "01:00:00"]]
    );
    assert_eq!(
        server
            .query_rows("SELECT ts FROM px WHERE id = 2")
            .await
            .expect("instant"),
        [["2024-01-02 00:00:00"]]
    );
}
