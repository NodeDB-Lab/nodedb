// SPDX-License-Identifier: BUSL-1.1

//! A window function in a query that groups is refused with SQLSTATE
//! `0A000`. The message names the derived-table form, which stays supported:
//! group in a derived table and apply the window outside it. A window in a
//! query that does not group is unaffected.

use crate::harness::TestServer;

async fn seed(srv: &TestServer) {
    for sql in [
        "CREATE COLLECTION t (id TEXT PRIMARY KEY, g TEXT, v INT) \
         WITH (engine='document_strict')",
        "INSERT INTO t (id, g, v) VALUES ('1', 'a', 1), ('2', 'a', 2), ('3', 'b', 5)",
    ] {
        srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

fn cells(rows: &[Vec<String>], col: usize) -> Vec<f64> {
    rows.iter()
        .map(|r| {
            r[col]
                .parse::<f64>()
                .unwrap_or_else(|e| panic!("cell {:?}: {e}", r[col]))
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_window_over_a_grouped_query_is_refused() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    for sql in [
        "SELECT g, SUM(SUM(v)) OVER () FROM t GROUP BY g",
        "SELECT g, COUNT(*) OVER () FROM t GROUP BY g",
        "SELECT g, rank() OVER (ORDER BY SUM(v)) FROM t GROUP BY g",
        "SELECT g, SUM(v)*100/SUM(SUM(v)) OVER () FROM t GROUP BY g",
    ] {
        let err = srv
            .exec(sql)
            .await
            .expect_err(&format!("{sql}: must be refused"));
        assert!(err.contains("SQLSTATE 0A000"), "{sql}: {err}");
        assert!(err.contains("derived table"), "{sql}: {err}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_window_over_a_derived_grouped_table_plans() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let sql = "SELECT g, SUM(s) OVER () AS w \
               FROM (SELECT g, SUM(v) AS s FROM t GROUP BY g) q ORDER BY g";
    let rows = srv
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(rows.len(), 2, "{sql}: {rows:?}");
    assert_eq!(rows[0][0], "a", "{sql}: {rows:?}");
    assert_eq!(rows[1][0], "b", "{sql}: {rows:?}");
    assert_eq!(cells(&rows, 1), vec![8.0, 8.0], "{sql}: {rows:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_window_in_a_query_without_grouping_plans() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let sql = "SELECT id, SUM(v) OVER () FROM t ORDER BY id";
    let rows = srv
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(rows.len(), 3, "{sql}: {rows:?}");
    assert_eq!(cells(&rows, 1), vec![8.0, 8.0, 8.0], "{sql}: {rows:?}");
}
