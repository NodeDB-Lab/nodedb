// SPDX-License-Identifier: BUSL-1.1

//! Regression test for #675: 0-row DELETE/UPDATE under concurrent INSERT.

use std::sync::Arc;

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_zero_row_delete_and_update_under_inserts() {
    let server = Arc::new(TestServer::start().await);

    for (name, engine) in [
        ("items_strict", "document_strict"),
        ("items_schemaless", "document_schemaless"),
    ] {
        server
            .exec(&format!(
                "CREATE COLLECTION {name} (id TEXT PRIMARY KEY, n INTEGER) WITH (engine='{engine}')"
            ))
            .await
            .unwrap();

        let (c1, h1) = server.connect_as("nodedb", "nodedb").await.unwrap();
        let (c2, h2) = server.connect_as("nodedb", "nodedb").await.unwrap();
        let (c3, h3) = server.connect_as("nodedb", "nodedb").await.unwrap();
        let (c4, h4) = server.connect_as("nodedb", "nodedb").await.unwrap();

        let t_ins = tokio::spawn(async move {
            for i in 0..40 {
                c1.simple_query(&format!("INSERT INTO {name} (id, n) VALUES ('k{i}', {i})"))
                    .await
                    .unwrap();
            }
        });

        let t_del = tokio::spawn(async move {
            for _ in 0..40 {
                let msgs = c2
                    .simple_query(&format!("DELETE FROM {name} WHERE n < 0"))
                    .await
                    .unwrap();
                let count: u64 = msgs
                    .iter()
                    .find_map(|m| match m {
                        tokio_postgres::SimpleQueryMessage::CommandComplete(n) => Some(*n),
                        _ => None,
                    })
                    .unwrap();
                assert_eq!(count, 0);
            }
        });

        let t_upd = tokio::spawn(async move {
            for _ in 0..40 {
                let msgs = c3
                    .simple_query(&format!("UPDATE {name} SET n = 1 WHERE n < 0"))
                    .await
                    .unwrap();
                let count: u64 = msgs
                    .iter()
                    .find_map(|m| match m {
                        tokio_postgres::SimpleQueryMessage::CommandComplete(n) => Some(*n),
                        _ => None,
                    })
                    .unwrap();
                assert_eq!(count, 0);
            }
        });

        let t_ret = tokio::spawn(async move {
            for _ in 0..20 {
                let msgs = c4
                    .simple_query(&format!("DELETE FROM {name} WHERE n < 0 RETURNING id"))
                    .await
                    .unwrap();
                let rows = msgs
                    .iter()
                    .filter(|m| matches!(m, tokio_postgres::SimpleQueryMessage::Row(_)))
                    .count();
                assert_eq!(rows, 0);
            }
        });

        t_ins.await.unwrap();
        t_del.await.unwrap();
        t_upd.await.unwrap();
        t_ret.await.unwrap();
        h1.abort();
        h2.abort();
        h3.abort();
        h4.abort();
    }
}
