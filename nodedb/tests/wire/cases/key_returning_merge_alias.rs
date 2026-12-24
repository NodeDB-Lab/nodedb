// SPDX-License-Identifier: BUSL-1.1

//! A key change answers `RETURNING`. A `MERGE` over a join source matches its
//! rows. Two timeseries columns renamed alike keep their own values.

use crate::harness::TestServer;

#[tokio::test]
async fn a_columnar_key_change_answers_returning() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION kr (sku TEXT PRIMARY KEY, qty INT) WITH (engine = 'columnar')")
        .await
        .expect("create");
    server
        .exec("INSERT INTO kr (sku, qty) VALUES ('s1', 5)")
        .await
        .expect("insert");
    let answered = server
        .query_rows("UPDATE kr SET sku = 's2' WHERE sku = 's1' RETURNING sku, qty")
        .await
        .expect("update");
    assert_eq!(answered, vec![vec!["s2".to_owned(), "5".to_owned()]]);
}

#[tokio::test]
async fn a_merge_over_a_join_source_matches_its_rows() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION mt (id TEXT PRIMARY KEY, k TEXT, v INT) \
         WITH (engine = 'document_strict')",
        "CREATE COLLECTION ms (id TEXT PRIMARY KEY, k TEXT, v INT) \
         WITH (engine = 'document_strict')",
        "INSERT INTO mt (id, k, v) VALUES ('r1', 'x', 0)",
        "INSERT INTO ms (id, k, v) VALUES ('r1', 'x', 7)",
    ] {
        server.exec(sql).await.expect("set up");
    }
    for source in [
        "SELECT o.id, o.v AS w FROM ms o JOIN ms p ON p.id = o.id",
        "SELECT l.id, l.w FROM ms o, LATERAL (SELECT i.id, i.v AS w FROM ms i WHERE i.k = o.k) l",
    ] {
        server
            .exec("UPDATE mt SET v = 0 WHERE id = 'r1'")
            .await
            .expect("reset");
        server
            .exec(&format!(
                "MERGE INTO mt USING ({source}) d ON mt.id = d.id \
                 WHEN MATCHED THEN UPDATE SET v = d.w"
            ))
            .await
            .expect("merge");
        let held = server.query_rows("SELECT v FROM mt").await.expect("read");
        assert_eq!(held, vec![vec!["7".to_owned()]], "source: {source}");
    }
}

#[tokio::test]
async fn timeseries_columns_renamed_alike_keep_their_values() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION da (ts BIGINT TIME_KEY, a INT, b INT) WITH (engine = 'timeseries')",
        )
        .await
        .expect("create");
    server
        .exec("INSERT INTO da (ts, a, b) VALUES (1, 10, 1)")
        .await
        .expect("insert");
    let answered = server
        .query_rows("SELECT a AS x, b AS x FROM da")
        .await
        .expect("select");
    assert_eq!(answered, vec![vec!["10".to_owned(), "1".to_owned()]]);
}
