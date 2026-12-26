// SPDX-License-Identifier: BUSL-1.1

//! Regression tests for `#692`: invalid `GEOMETRY` text inside a transaction
//! on `spatial` and `columnar` collections must fail at statement time with a
//! WKT parse error (class `22`), never succeed with `INSERT 0 1` and fail at
//! `COMMIT` with retryable `40001`.

use crate::harness::TestServer;

fn is_wkt_data_error(err: &str) -> bool {
    let lower = err.to_ascii_lowercase();
    (err.contains("22000") || err.contains("22P02") || lower.contains("wkt"))
        && !err.contains("40001")
}

#[tokio::test]
async fn invalid_geometry_insert_and_update_fail_at_statement_in_txn() {
    let server = TestServer::start().await;

    for (coll, engine) in [("places_sp", "spatial"), ("places_col", "columnar")] {
        server
            .exec(&format!(
                "CREATE COLLECTION {coll} (id TEXT PRIMARY KEY, geom GEOMETRY) WITH (engine='{engine}')"
            ))
            .await
            .unwrap_or_else(|e| panic!("create {coll}: {e}"));

        // Single bad INSERT inside BEGIN must fail immediately with class 22.
        server.exec("BEGIN").await.expect("begin single bad");
        let err = server
            .exec(&format!(
                "INSERT INTO {coll} (id, geom) VALUES ('bad', 'nonsense')"
            ))
            .await
            .expect_err("invalid WKT INSERT in transaction must fail immediately");
        assert!(
            is_wkt_data_error(&err),
            "{engine}: expected class-22 WKT error (not 40001), got: {err}"
        );
        server.exec("ROLLBACK").await.expect("rollback single bad");

        // Good row followed by bad row: bad row fails immediately, ROLLBACK leaves 0 rows.
        server.exec("BEGIN").await.expect("begin mixed");
        server
            .exec(&format!(
                "INSERT INTO {coll} (id, geom) VALUES ('good', 'POINT(1 2)')"
            ))
            .await
            .expect("valid WKT INSERT succeeds");
        let err = server
            .exec(&format!(
                "INSERT INTO {coll} (id, geom) VALUES ('bad', 'nonsense')"
            ))
            .await
            .expect_err("second invalid WKT INSERT in transaction must fail immediately");
        assert!(
            is_wkt_data_error(&err),
            "{engine}: expected class-22 WKT error on mixed batch, got: {err}"
        );
        server.exec("ROLLBACK").await.expect("rollback mixed");
        let rows = server
            .query_text(&format!("SELECT id FROM {coll}"))
            .await
            .expect("select after rollback");
        assert!(rows.is_empty(), "{engine}: expected 0 rows, got {rows:?}");

        // Valid geometry commits cleanly.
        server.exec("BEGIN").await.expect("begin valid");
        server
            .exec(&format!(
                "INSERT INTO {coll} (id, geom) VALUES ('good', 'POINT(1 2)')"
            ))
            .await
            .expect("valid WKT INSERT");
        server.exec("COMMIT").await.expect("commit valid");
        let rows = server
            .query_text(&format!("SELECT id FROM {coll}"))
            .await
            .expect("select committed");
        assert_eq!(rows, vec!["good".to_string()]);

        // UPDATE setting invalid geometry inside BEGIN fails immediately with class 22.
        server.exec("BEGIN").await.expect("begin bad update");
        let err = server
            .exec(&format!(
                "UPDATE {coll} SET geom = 'nonsense' WHERE id = 'good'"
            ))
            .await
            .expect_err("invalid WKT UPDATE in transaction must fail immediately");
        assert!(
            is_wkt_data_error(&err),
            "{engine}: expected class-22 WKT error on UPDATE, got: {err}"
        );
        server.exec("ROLLBACK").await.expect("rollback bad update");
    }
}
