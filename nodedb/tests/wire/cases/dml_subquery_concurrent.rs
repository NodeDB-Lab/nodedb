// SPDX-License-Identifier: BUSL-1.1

//! Regression test for `#755`: concurrent autocommit `UPDATE` statements with
//! `WHERE <condition> AND id IN (SELECT ...)` must recheck `<condition>`
//! atomically at write time so each row is updated at most once.

use std::sync::Arc;

use crate::harness::TestServer;

#[tokio::test]
async fn concurrent_update_where_cond_and_in_subquery_updates_each_row_once() {
    let server = Arc::new(TestServer::start().await);

    server
        .exec(
            "CREATE COLLECTION r_queue \
             (id TEXT PRIMARY KEY, status TEXT NOT NULL, n BIGINT NOT NULL) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create collection");
    for i in 0..40 {
        server
            .exec(&format!(
                "INSERT INTO r_queue (id, status, n) VALUES ('r{i}', 'q', 0)"
            ))
            .await
            .expect("seed row");
    }

    let mut handles = Vec::new();
    for _ in 0..4 {
        let srv = Arc::clone(&server);
        handles.push(tokio::spawn(async move {
            let (client, _bg) = srv.connect_as("nodedb", "").await.expect("connect worker");
            let mut claimed = Vec::new();
            for _ in 0..20 {
                let msgs = client
                    .simple_query(
                        "UPDATE r_queue SET status = 'l', n = n + 1 \
                         WHERE status = 'q' AND id IN \
                         (SELECT id FROM r_queue WHERE status = 'q' LIMIT 4) \
                         RETURNING id",
                    )
                    .await
                    .expect("claim batch");
                for msg in msgs {
                    if let tokio_postgres::SimpleQueryMessage::Row(row) = msg
                        && let Some(id) = row.get(0)
                    {
                        claimed.push(id.to_string());
                    }
                }
            }
            claimed
        }));
    }

    let mut all_claimed = Vec::new();
    for h in handles {
        all_claimed.extend(h.await.expect("worker join"));
    }

    let max_n = server
        .query_text("SELECT max(n) FROM r_queue")
        .await
        .expect("select max(n)");
    assert_eq!(
        max_n,
        vec!["1".to_string()],
        "every row must be updated exactly once, got max(n) = {max_n:?}"
    );
    assert_eq!(
        all_claimed.len(),
        40,
        "expected exactly 40 claimed rows across 4 workers, got {}",
        all_claimed.len()
    );
}
