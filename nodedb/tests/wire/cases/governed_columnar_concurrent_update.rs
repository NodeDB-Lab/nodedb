// SPDX-License-Identifier: BUSL-1.1

//! Concurrent governed UPDATEs of one columnar row each land. An update the
//! write policy decides per row resolves its row image first. A write that
//! finds the key held by another write must still hold its image to the row
//! it read, so no acknowledged update is lost.

use crate::harness::TestServer;

const PASSWORD: &str = "Pw0rd-Pw0rd-1";
const WRITERS: usize = 4;
const UPDATES_PER_WRITER: usize = 25;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_acknowledged_governed_columnar_update_lands() {
    let server = TestServer::start().await;
    let user = "gc_writer";
    server
        .exec("CREATE COLLECTION gc_counter (id INT PRIMARY KEY, n INT, owner TEXT) WITH (engine='columnar')")
        .await
        .expect("create gc_counter");
    server
        .exec(&format!(
            "INSERT INTO gc_counter (id, n, owner) VALUES (1, 0, '{user}')"
        ))
        .await
        .expect("seed gc_counter");
    server
        .exec(&format!("CREATE USER {user} PASSWORD '{PASSWORD}'"))
        .await
        .expect("create user");
    server
        .exec(&format!("GRANT ROLE readwrite TO {user}"))
        .await
        .expect("grant readwrite");
    server
        .exec(
            "CREATE RLS POLICY gc_counter_owner ON gc_counter FOR WRITE \
             USING (owner = $auth.username)",
        )
        .await
        .expect("create write policy");

    let mut tasks = Vec::new();
    for _ in 0..WRITERS {
        let (client, handle) = server
            .connect_as(user, PASSWORD)
            .await
            .expect("connect as the writer");
        tasks.push(tokio::spawn(async move {
            let mut acknowledged = 0usize;
            for _ in 0..UPDATES_PER_WRITER {
                if client
                    .simple_query("UPDATE gc_counter SET n = n + 1 WHERE id = 1")
                    .await
                    .is_ok()
                {
                    acknowledged += 1;
                }
            }
            handle.abort();
            acknowledged
        }));
    }
    let mut acknowledged = 0usize;
    for task in tasks {
        acknowledged += task.await.expect("writer task");
    }

    let rows = server
        .query_text("SELECT n FROM gc_counter WHERE id = 1")
        .await
        .expect("read the counter");
    assert_eq!(
        rows,
        vec![acknowledged.to_string()],
        "every acknowledged update must add one to the counter"
    );
}
