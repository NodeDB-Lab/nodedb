// SPDX-License-Identifier: BUSL-1.1

//! Spatial predicates in `WHERE` accept geometry expressions in the first
//! position (`ST_Contains(ST_Buffer(...), geom)`) and per-row column
//! expressions (`ST_Intersects(ST_Buffer(geom, ...), ...)`).

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn where_st_contains_accepts_buffer_expression_first_arg() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION sp_expr (id TEXT PRIMARY KEY, name TEXT, geom GEOMETRY) \
             WITH (engine='spatial')",
        )
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO sp_expr (id, name, geom) VALUES \
             ('inside', 'near', ST_Point(0.001, 0.001)), \
             ('outside', 'far', ST_Point(10.0, 10.0))",
        )
        .await
        .unwrap();

    // Geometry expression as first argument: ST_Contains(ST_Buffer(...), geom).
    let rows = server
        .query_rows(
            "SELECT name FROM sp_expr \
             WHERE ST_Contains(ST_Buffer(ST_Point(0, 0), 1000), geom)",
        )
        .await
        .expect("ST_Contains(ST_Buffer(...), geom) must succeed");
    assert_eq!(rows, vec![vec!["near".to_string()]]);

    // Both arguments transformed (no bare column arg): falls back to per-row scan.
    let rows_both = server
        .query_rows(
            "SELECT name FROM sp_expr \
             WHERE ST_Intersects(ST_Buffer(geom, 10), ST_Buffer(ST_Point(0, 0), 1000))",
        )
        .await
        .expect("ST_Intersects with expressions on both sides must fall back to per-row scan");
    assert_eq!(rows_both, vec![vec!["near".to_string()]]);
}
