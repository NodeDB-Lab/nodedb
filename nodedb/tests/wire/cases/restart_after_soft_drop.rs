// SPDX-License-Identifier: BUSL-1.1

//! A node restarts after `DROP COLLECTION` of a written `document_strict`
//! collection, and `UNDROP COLLECTION` returns its rows.
//!
//! A soft-dropped collection seeds no document config at boot. WAL replay
//! reads each installed write under the schema the write record carries.

use crate::harness::TestServer;

async fn rows(server: &TestServer, name: &str) -> Vec<(String, String)> {
    let mut rows: Vec<(String, String)> = server
        .query_rows(&format!("SELECT id, name FROM {name}"))
        .await
        .expect("select")
        .into_iter()
        .map(|r| (r[0].clone(), r[1].clone()))
        .collect();
    rows.sort();
    rows
}

async fn drop_restart_undrop(name: &str, engine: &str) {
    let server = TestServer::start().await;
    for sql in [
        format!(
            "CREATE COLLECTION {name} (id INT PRIMARY KEY, name TEXT) WITH (engine='{engine}')"
        ),
        format!("INSERT INTO {name} (id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c')"),
        format!("UPDATE {name} SET name = 'bb' WHERE id = 2"),
        format!("DELETE FROM {name} WHERE id = 3"),
        format!("DROP COLLECTION {name}"),
    ] {
        server
            .exec(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path(dir).await;

    server
        .exec(&format!("UNDROP COLLECTION {name}"))
        .await
        .expect("UNDROP after restart");
    assert_eq!(
        rows(&server, name).await,
        vec![("1".into(), "a".into()), ("2".into(), "bb".into())]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_strict_collection_does_not_stop_the_restart() {
    drop_restart_undrop("soft_drop_strict", "document_strict").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_schemaless_collection_still_restarts() {
    drop_restart_undrop("soft_drop_schemaless", "document_schemaless").await;
}
