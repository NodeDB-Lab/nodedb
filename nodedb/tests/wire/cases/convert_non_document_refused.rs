// SPDX-License-Identifier: BUSL-1.1

//! `CONVERT COLLECTION` must refuse non-document source engines and populated
//! conversions to `kv`, preserving all existing rows across queries and restart.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn convert_non_document_and_populated_to_kv_refused_preserving_rows() {
    let srv = TestServer::start().await;

    srv.exec(
        "CREATE COLLECTION conv_col (id TEXT PRIMARY KEY, name TEXT) WITH (engine='columnar')",
    )
    .await
    .unwrap();
    srv.exec("INSERT INTO conv_col (id, name) VALUES ('1', 'a'), ('2', 'b'), ('3', 'c')")
        .await
        .unwrap();

    srv.exec(
        "CREATE COLLECTION conv_ts (at TIMESTAMP TIME_KEY, name TEXT) WITH (engine='timeseries')",
    )
    .await
    .unwrap();
    srv.exec(
        "INSERT INTO conv_ts (at, name) VALUES \
         ('2026-01-01 00:00:01', 'a'), \
         ('2026-01-01 00:00:02', 'b'), \
         ('2026-01-01 00:00:03', 'c')",
    )
    .await
    .unwrap();

    srv.exec("CREATE COLLECTION conv_kv (key TEXT PRIMARY KEY, name TEXT) WITH (engine='kv')")
        .await
        .unwrap();
    srv.exec("INSERT INTO conv_kv (key, name) VALUES ('1', 'a'), ('2', 'b'), ('3', 'c')")
        .await
        .unwrap();

    srv.exec("CREATE COLLECTION conv_doc (id TEXT PRIMARY KEY, name TEXT)")
        .await
        .unwrap();
    srv.exec("INSERT INTO conv_doc (id, name) VALUES ('1', 'a'), ('2', 'b')")
        .await
        .unwrap();

    for sql in [
        "CONVERT COLLECTION conv_col TO document_schemaless",
        "CONVERT COLLECTION conv_ts TO document_schemaless",
        "CONVERT COLLECTION conv_kv TO document_schemaless",
        "CONVERT COLLECTION conv_doc TO kv (id TEXT PRIMARY KEY, name TEXT)",
    ] {
        srv.expect_error(sql, "0A000").await;
    }

    assert_eq!(
        srv.query_rows("SELECT id FROM conv_col")
            .await
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        srv.query_rows("SELECT name FROM conv_ts")
            .await
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        srv.query_rows("SELECT key FROM conv_kv")
            .await
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        srv.query_rows("SELECT name FROM conv_kv WHERE key = '1'")
            .await
            .unwrap(),
        vec![vec!["a".to_string()]]
    );
    assert_eq!(
        srv.query_rows("SELECT id FROM conv_doc")
            .await
            .unwrap()
            .len(),
        2
    );

    let (srv, dir) = srv.take_dir();
    srv.graceful_shutdown().await;
    let (srv, _dir) = TestServer::open_on_path(dir).await;

    assert_eq!(
        srv.query_rows("SELECT id FROM conv_col")
            .await
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        srv.query_rows("SELECT name FROM conv_ts")
            .await
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        srv.query_rows("SELECT key FROM conv_kv")
            .await
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        srv.query_rows("SELECT id FROM conv_doc")
            .await
            .unwrap()
            .len(),
        2
    );
}
