// SPDX-License-Identifier: BUSL-1.1

//! In HAVING, a name that is both an input column (or plain GROUP BY key) and
//! a SELECT alias binds to the input column. A name that is only an alias
//! still reads the aggregate.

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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn having_binds_a_key_column_before_a_select_alias() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let sql = "SELECT SUM(v) AS g FROM t GROUP BY g HAVING g = 'a'";
    let rows = srv
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(rows.len(), 1, "{sql}: {rows:?}");
    let sum: f64 = rows[0][0]
        .parse()
        .unwrap_or_else(|e| panic!("{sql}: {:?}: {e}", rows[0][0]));
    assert_eq!(sum, 3.0, "{sql}: {rows:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn having_reads_an_alias_that_names_no_column() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let sql = "SELECT g, SUM(v) AS s FROM t GROUP BY g HAVING s > 2 ORDER BY g";
    let rows = srv
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(rows.len(), 2, "{sql}: {rows:?}");
    assert_eq!(rows[0][0], "a", "{sql}: {rows:?}");
    assert_eq!(rows[1][0], "b", "{sql}: {rows:?}");
    let sums: Vec<f64> = rows.iter().map(|r| r[1].parse().unwrap()).collect();
    assert_eq!(sums, vec![3.0, 5.0], "{sql}: {rows:?}");
}
