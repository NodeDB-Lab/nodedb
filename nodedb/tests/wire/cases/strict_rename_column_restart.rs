// SPDX-License-Identifier: BUSL-1.1

//! A strict collection that took writes before a `RENAME COLUMN` starts again,
//! with each value under the new name.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_restarts_after_a_column_rename() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION rename_replay (id INT PRIMARY KEY, a TEXT, b TEXT) \
         WITH (engine='document_strict')",
        "INSERT INTO rename_replay (id, a, b) VALUES (1, 'A', 'B')",
        "ALTER TABLE rename_replay RENAME COLUMN b TO b2",
        "INSERT INTO rename_replay (id, a, b2) VALUES (2, 'C', 'D')",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path(dir).await;

    let rows = server
        .query_rows("SELECT a, b2 FROM rename_replay ORDER BY id")
        .await
        .expect("read after the restart");
    assert_eq!(rows, [["A", "B"], ["C", "D"]]);
}
