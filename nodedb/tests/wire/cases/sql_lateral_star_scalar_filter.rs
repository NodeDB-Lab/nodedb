// SPDX-License-Identifier: BUSL-1.1

//! A star over a LATERAL side keeps its columns when WHERE compares a scalar
//! subquery beside another condition.

use crate::harness::TestServer;

#[tokio::test]
async fn a_lateral_star_keeps_its_columns_under_a_scalar_filter() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION ls_t (id TEXT PRIMARY KEY, g TEXT, n INT) \
         WITH (engine='document_strict')",
        "CREATE COLLECTION ls_r (id TEXT PRIMARY KEY, g TEXT, name TEXT) \
         WITH (engine='document_strict')",
        "INSERT INTO ls_t (id, g, n) VALUES ('1', 'a', 5)",
        "INSERT INTO ls_r (id, g, name) VALUES ('1', 'a', 'one')",
    ] {
        server.exec(sql).await.unwrap();
    }
    for predicate in [
        "t.n > (SELECT count(*) FROM ls_r)",
        "t.n > (SELECT count(*) FROM ls_r) AND t.n > 0",
        "t.n > 0 AND (t.n = 1 OR t.n > (SELECT count(*) FROM ls_r))",
        "t.g IN (SELECT g FROM ls_r)",
    ] {
        for tail in ["LIMIT 1", "ORDER BY ls_r.name LIMIT 1"] {
            let sql = format!(
                "SELECT l.* FROM ls_t t CROSS JOIN LATERAL \
                 (SELECT ls_r.name AS name FROM ls_r WHERE ls_r.g = t.g {tail}) l \
                 WHERE {predicate}"
            );
            let rows = server.query_rows(&sql).await.unwrap();
            assert_eq!(rows, vec![vec!["one"]], "{sql}");
        }
    }

    // A computed outer column wraps the LATERAL, and the filter wraps both.
    let sql = "SELECT l.*, upper(t.g) AS m FROM ls_t t CROSS JOIN LATERAL \
               (SELECT ls_r.name AS name FROM ls_r WHERE ls_r.g = t.g LIMIT 1) l \
               WHERE t.g IN (SELECT g FROM ls_r)";
    let rows = server.query_rows(sql).await.unwrap();
    assert_eq!(rows, vec![vec!["one", "A"]], "{sql}");
}
