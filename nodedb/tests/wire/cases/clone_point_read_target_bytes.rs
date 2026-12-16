// SPDX-License-Identifier: BUSL-1.1

//! A point read the clone's own storage answers returns the stored row as it
//! is. Every column of a target-resident KV row comes back, not the first
//! element of a reshaped array.

use crate::harness::TestServer;

fn first_row(msgs: &[tokio_postgres::SimpleQueryMessage]) -> Vec<Option<String>> {
    for msg in msgs {
        if let tokio_postgres::SimpleQueryMessage::Row(row) = msg {
            return (0..row.len())
                .map(|i| row.get(i).map(str::to_owned))
                .collect();
        }
    }
    Vec::new()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_target_point_read_returns_every_stored_column() {
    let server = TestServer::start().await;
    let client = &*server.client;

    for sql in [
        "CREATE DATABASE cpr_src",
        "USE DATABASE cpr_src",
        "CREATE COLLECTION items (k STRING PRIMARY KEY, a STRING, b STRING) WITH (engine='kv')",
        "INSERT INTO items (k, a, b) VALUES ('s1', 'src-a', 'src-b')",
        "USE DATABASE default",
        "CLONE DATABASE cpr_clone FROM cpr_src LATEST",
        "USE DATABASE cpr_clone",
        "INSERT INTO items (k, a, b) VALUES ('t1', 'tgt-a', 'tgt-b')",
    ] {
        client
            .simple_query(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    let msgs = client
        .simple_query("SELECT k, a, b FROM items WHERE k = 't1'")
        .await
        .expect("point read on the clone");
    assert_eq!(
        first_row(&msgs),
        vec![
            Some("t1".to_string()),
            Some("tgt-a".to_string()),
            Some("tgt-b".to_string())
        ]
    );
}
