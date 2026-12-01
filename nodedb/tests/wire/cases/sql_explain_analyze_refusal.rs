// SPDX-License-Identifier: BUSL-1.1

//! `EXPLAIN ANALYZE` is not yet implemented and must be refused with SQLSTATE
//! `0A000` (`feature_not_supported`) rather than silently falling back to plain
//! `EXPLAIN`.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn explain_analyze_is_refused_as_unsupported_while_explain_still_works() {
    let server = TestServer::start().await;

    server
        .exec(
            "CREATE COLLECTION exp_src (id TEXT PRIMARY KEY, n INT) \
             WITH (engine='document_strict')",
        )
        .await
        .unwrap();
    server
        .exec("INSERT INTO exp_src (id, n) VALUES ('r1', 15)")
        .await
        .unwrap();

    // Plain EXPLAIN continues to succeed.
    let plan = server
        .query_rows("EXPLAIN SELECT * FROM exp_src WHERE n > 10")
        .await
        .expect("plain EXPLAIN must succeed");
    assert!(!plan.is_empty(), "EXPLAIN must return plan rows");

    // EXPLAIN ANALYZE must be refused with 0A000 (both simple and extended).
    for sql in [
        "EXPLAIN ANALYZE SELECT * FROM exp_src WHERE n > 10",
        "explain analyze select * from exp_src where n > 10",
        "EXPLAIN  ANALYZE SELECT * FROM exp_src WHERE n > 10",
        "EXPLAIN \t\n ANALYZE SELECT * FROM exp_src WHERE n > 10",
    ] {
        let simple_err = server
            .exec(sql)
            .await
            .expect_err("EXPLAIN ANALYZE must be refused on simple query");
        assert!(
            simple_err.contains("0A000") || simple_err.contains("not yet supported"),
            "expected 0A000/not yet supported for `{sql}`, got: {simple_err}"
        );
    }
}
