// SPDX-License-Identifier: BUSL-1.1

//! Regression tests for `engine='vector'` (`vector_primary`) operations:
//! - `#720`: `CREATE INDEX` and `CREATE UNIQUE INDEX` refused with `0A000`.
//! - `#721`: Unfiltered `SELECT count(*)` stays accurate across `INSERT`/`DELETE`.
//! - `#722`: `ORDER BY vector_distance(...)` returns the stored vector column.
//! - `#724`: `CREATE SEARCH INDEX` / `CREATE FULLTEXT INDEX` refused with `0A000`.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vector_primary_refuses_secondary_and_unique_indexes() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION ve_720 (id TEXT PRIMARY KEY, n BIGINT, e VECTOR(2) NOT NULL) \
             WITH (engine='vector', vector_field='e', dim=2)",
        )
        .await
        .unwrap();
    server
        .exec("INSERT INTO ve_720 (id, n, e) VALUES ('1', 7, '[1,0]')")
        .await
        .unwrap();

    for ddl in [
        "CREATE INDEX ve_720_n ON ve_720 (n)",
        "CREATE UNIQUE INDEX ve_720_nu ON ve_720 (n)",
    ] {
        let err = server.exec(ddl).await.expect_err(ddl);
        assert!(
            err.contains("0A000") || err.contains("does not support"),
            "{ddl}: unexpected error: {err}"
        );
    }

    let rows = server
        .query_rows("SELECT id FROM ve_720 WHERE n = 7")
        .await
        .unwrap();
    assert_eq!(rows, vec![vec!["1"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vector_primary_count_star_updates_after_insert_and_delete() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION vi_721 (id TEXT PRIMARY KEY, e VECTOR(2) NOT NULL) \
             WITH (engine='vector', vector_field='e', dim=2)",
        )
        .await
        .unwrap();
    server
        .exec("INSERT INTO vi_721 (id, e) VALUES ('1', '[1,0]'), ('2', '[1,0]')")
        .await
        .unwrap();

    assert_eq!(
        server
            .query_rows("SELECT count(*) FROM vi_721")
            .await
            .unwrap(),
        vec![vec!["2"]]
    );

    server
        .exec("INSERT INTO vi_721 (id, e) VALUES ('3', '[1,0]')")
        .await
        .unwrap();
    assert_eq!(
        server
            .query_rows("SELECT count(*) FROM vi_721")
            .await
            .unwrap(),
        vec![vec!["3"]]
    );

    server.exec("DELETE FROM vi_721").await.unwrap();
    assert_eq!(
        server
            .query_rows("SELECT count(*) FROM vi_721")
            .await
            .unwrap(),
        vec![vec!["0"]]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vector_primary_distance_search_returns_vector_column() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION pv_722 (id TEXT PRIMARY KEY, tag TEXT, emb VECTOR(2) NOT NULL) \
             WITH (engine='vector', vector_field='emb', dim=2, metric='cosine')",
        )
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO pv_722 (id, tag, emb) VALUES \
             ('a', 'red', '[1.0,0.0]'), ('b', 'blue', '[0.0,1.0]')",
        )
        .await
        .unwrap();

    let rows = server
        .query_rows(
            "SELECT id, tag, emb FROM pv_722 \
             ORDER BY vector_distance(emb, '[0.25,0.75]') LIMIT 2",
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0], "b");
    assert_eq!(rows[0][1], "blue");
    assert!(!rows[0][2].is_empty() && rows[0][2] != "NULL");
    assert_eq!(rows[1][0], "a");
    assert_eq!(rows[1][1], "red");
    assert!(!rows[1][2].is_empty() && rows[1][2] != "NULL");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vector_primary_search_index_matches_existing_and_new_rows() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION vf_724 (id TEXT PRIMARY KEY, a TEXT NOT NULL, e VECTOR(2) NOT NULL) \
             WITH (engine='vector', vector_field='e', dim=2)",
        )
        .await
        .unwrap();
    server
        .exec("INSERT INTO vf_724 (id, a, e) VALUES ('1', 'machine learning', '[1,0]')")
        .await
        .unwrap();

    // Backfill pre-existing sidecar row on CREATE SEARCH INDEX.
    server
        .exec("CREATE SEARCH INDEX ON vf_724 (a)")
        .await
        .unwrap();
    assert_eq!(
        server
            .query_rows("SELECT id FROM vf_724 WHERE text_match(a, 'learning') ORDER BY id")
            .await
            .unwrap(),
        vec![vec!["1"]]
    );

    // Forward-index newly inserted row.
    server
        .exec("INSERT INTO vf_724 (id, a, e) VALUES ('2', 'learning to cook', '[0,1]')")
        .await
        .unwrap();
    assert_eq!(
        server
            .query_rows("SELECT id FROM vf_724 WHERE text_match(a, 'learning') ORDER BY id")
            .await
            .unwrap(),
        vec![vec!["1"], vec!["2"]]
    );

    // Re-index updated row: old word disappears, new word matches.
    server
        .exec("UPDATE vf_724 SET a = 'rust systems' WHERE id = '1'")
        .await
        .unwrap();
    assert_eq!(
        server
            .query_rows("SELECT id FROM vf_724 WHERE text_match(a, 'learning') ORDER BY id")
            .await
            .unwrap(),
        vec![vec!["2"]]
    );
    assert_eq!(
        server
            .query_rows("SELECT id FROM vf_724 WHERE text_match(a, 'rust') ORDER BY id")
            .await
            .unwrap(),
        vec![vec!["1"]]
    );

    // Remove deleted row from FTS index.
    server
        .exec("DELETE FROM vf_724 WHERE id = '2'")
        .await
        .unwrap();
    assert!(
        server
            .query_rows("SELECT id FROM vf_724 WHERE text_match(a, 'learning')")
            .await
            .unwrap()
            .is_empty()
    );
}
