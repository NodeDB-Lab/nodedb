// SPDX-License-Identifier: BUSL-1.1

//! Regression test for issue #612: two concurrent sessions running
//! `BEGIN; SELECT stock FROM p WHERE id = 'p1'; UPDATE p SET stock = stock - 1 WHERE id = 'p1';
//! INSERT INTO o (id, buyer) VALUES (...); COMMIT;` on `document_strict` collections must not
//! wedge later `COMMIT`s on the node, either immediately or after a restart.

use std::time::Duration;

use crate::harness::TestServer;

async fn run_load(
    client: tokio_postgres::Client,
    tag: &'static str,
    iters: usize,
) -> (usize, usize) {
    let mut committed = 0usize;
    let mut aborted = 0usize;
    for i in 1..=iters {
        let step = tokio::time::timeout(Duration::from_secs(10), async {
            client.simple_query("BEGIN").await?;
            let _ = client
                .simple_query("SELECT stock FROM p WHERE id = 'p1'")
                .await?;
            client
                .simple_query("UPDATE p SET stock = stock - 1 WHERE id = 'p1'")
                .await?;
            client
                .simple_query(&format!(
                    "INSERT INTO o (id, buyer) VALUES ('{tag}{i}', '{tag}')"
                ))
                .await?;
            client.simple_query("COMMIT").await
        })
        .await
        .unwrap_or_else(|_| panic!("session {tag} iter {i} hung past 10s deadline"));

        match step {
            Ok(_) => committed += 1,
            Err(_) => {
                aborted += 1;
                let _ = client.simple_query("ROLLBACK").await;
            }
        }
    }
    (committed, aborted)
}

#[tokio::test]
async fn concurrent_read_update_insert_commit_does_not_wedge_node_or_restart() {
    let srv = TestServer::start().await;

    srv.exec(
        "CREATE COLLECTION p (id TEXT PRIMARY KEY, stock INT) WITH (engine='document_strict')",
    )
    .await
    .expect("create p");
    srv.exec(
        "CREATE COLLECTION o (id TEXT PRIMARY KEY, buyer TEXT) WITH (engine='document_strict')",
    )
    .await
    .expect("create o");
    srv.exec("INSERT INTO p (id, stock) VALUES ('p1', 1000)")
        .await
        .expect("seed p1");

    let pass = format!("pw_{}", uuid::Uuid::new_v4().simple());
    srv.exec(&format!("CREATE USER c612_u2 PASSWORD '{pass}'"))
        .await
        .expect("create second user");
    srv.exec("GRANT ALL ON DATABASE default TO c612_u2")
        .await
        .expect("grant on default");

    let (c1, _h1) = srv
        .connect_as("c612_u2", &pass)
        .await
        .expect("connect session 1");
    let (c2, _h2) = srv
        .connect_as("c612_u2", &pass)
        .await
        .expect("connect session 2");

    let ((ok1, _), (ok2, _)) = tokio::join!(run_load(c1, "a", 30), run_load(c2, "b", 30));
    assert!(ok1 + ok2 > 0, "at least some transactions must commit");

    // A subsequent COMMIT on the same node must complete promptly (not wedge).
    let next = tokio::time::timeout(Duration::from_secs(10), async {
        srv.client.simple_query("BEGIN").await?;
        srv.client
            .simple_query("INSERT INTO o (id, buyer) VALUES ('probe', 'x')")
            .await?;
        srv.client.simple_query("COMMIT").await
    })
    .await
    .expect("subsequent COMMIT must not hang after concurrent conflict");
    next.expect("subsequent COMMIT must succeed");

    // Restart the node and verify COMMIT still succeeds promptly.
    let (srv, dir) = srv.take_dir();
    srv.graceful_shutdown().await;
    let (srv2, _dir) = TestServer::open_on_path(dir).await;

    let after_restart = tokio::time::timeout(Duration::from_secs(10), async {
        srv2.client.simple_query("BEGIN").await?;
        srv2.client
            .simple_query("INSERT INTO o (id, buyer) VALUES ('after_restart', 'x')")
            .await?;
        srv2.client.simple_query("COMMIT").await
    })
    .await
    .expect("COMMIT after restart must not hang");
    after_restart.expect("COMMIT after restart must succeed");
}
