// SPDX-License-Identifier: BUSL-1.1

//! Wire tests ensuring standalone `SELECT ... INTO` returns SQLSTATE 0A000.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn standalone_select_into_is_refused() {
    let srv = TestServer::start().await;
    srv.exec("CREATE TABLE select_into_src (id INT PRIMARY KEY, v TEXT)")
        .await
        .expect("create source table");
    srv.exec("INSERT INTO select_into_src VALUES (1, 'a')")
        .await
        .expect("insert row");

    for sql in [
        "SELECT 1 INTO select_into_const_dst",
        "SELECT * INTO select_into_dst FROM select_into_src",
        "SELECT * INTO TEMP select_into_tmp FROM select_into_src",
    ] {
        let err = srv
            .exec(sql)
            .await
            .expect_err(&format!("standalone SELECT INTO must be refused: {sql}"));
        assert!(
            err.contains("SQLSTATE 0A000"),
            "expected SQLSTATE 0A000 for `{sql}`, got: {err}"
        );
    }
}
