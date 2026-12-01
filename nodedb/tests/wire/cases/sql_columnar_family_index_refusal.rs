// SPDX-License-Identifier: BUSL-1.1

//! Columnar-family engines (`columnar`, `spatial`, `timeseries`) do not maintain
//! secondary document indexes, so `CREATE [UNIQUE] INDEX` must refuse with
//! SQLSTATE `0A000` instead of leaving an unmaintained phantom index.

use crate::harness::TestServer;

const FEATURE_NOT_SUPPORTED: &str = "0A000";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_family_refuses_secondary_and_unique_indexes() {
    let server = TestServer::start().await;

    server
        .exec("CREATE COLLECTION col_tbl (id TEXT PRIMARY KEY, code TEXT) WITH (engine='columnar')")
        .await
        .unwrap();
    server
        .exec(
            "CREATE COLLECTION ts_tbl (ts TIMESTAMP TIME_KEY, sensor TEXT, val FLOAT) \
             WITH (engine='timeseries', time_field='ts')",
        )
        .await
        .unwrap();
    server
        .exec(
            "CREATE COLLECTION sp_tbl (id TEXT PRIMARY KEY, geom GEOMETRY SPATIAL_INDEX, tag TEXT) \
             WITH (engine='spatial')",
        )
        .await
        .unwrap();

    // Seed duplicate values on `col_tbl(code)` so pre-existing duplicates are covered too.
    server
        .exec("INSERT INTO col_tbl (id, code) VALUES ('1', 'dup'), ('2', 'dup')")
        .await
        .unwrap();

    for stmt in [
        "CREATE INDEX idx_col_code ON col_tbl (code)",
        "CREATE UNIQUE INDEX idx_col_code_u ON col_tbl (code)",
        "CREATE INDEX idx_ts_sensor ON ts_tbl (sensor)",
        "CREATE UNIQUE INDEX idx_ts_sensor_u ON ts_tbl (sensor)",
        "CREATE INDEX idx_sp_tag ON sp_tbl (tag)",
        "CREATE UNIQUE INDEX idx_sp_tag_u ON sp_tbl (tag)",
    ] {
        server.expect_error(stmt, FEATURE_NOT_SUPPORTED).await;
    }

    // No refused index may linger in SHOW INDEXES.
    let shown = server.query_text("SHOW INDEXES").await.unwrap();
    assert!(
        !shown.iter().any(|n| n.starts_with("idx_")),
        "refused columnar-family indexes must not register in SHOW INDEXES, got: {shown:?}"
    );
}
