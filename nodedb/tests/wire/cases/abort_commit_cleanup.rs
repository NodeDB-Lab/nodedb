// SPDX-License-Identifier: BUSL-1.1

//! An aborted `COMMIT` (such as a `40001` serialization conflict) must run the
//! full rollback cleanup: discard buffered `NOTIFY` messages and release any
//! session state so a subsequent block never inherits them.

use std::time::Duration;

use tokio_postgres::{AsyncMessage, NoTls};

use crate::harness::TestServer;

struct NotifyListener {
    client: tokio_postgres::Client,
    rx: tokio::sync::mpsc::UnboundedReceiver<tokio_postgres::Notification>,
    _task: tokio::task::JoinHandle<()>,
}

impl NotifyListener {
    async fn connect(pg_port: u16) -> Self {
        let conn_str = format!("host=127.0.0.1 port={pg_port} user=nodedb dbname=default");
        let (client, mut connection) = tokio_postgres::connect(&conn_str, NoTls)
            .await
            .expect("listener connect");
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            loop {
                match futures::future::poll_fn(|cx| connection.poll_message(cx)).await {
                    Some(Ok(AsyncMessage::Notification(n))) => {
                        let _ = tx.send(n);
                    }
                    Some(Ok(_)) => {}
                    Some(Err(_)) | None => break,
                }
            }
        });
        Self {
            client,
            rx,
            _task: task,
        }
    }

    async fn collect(&mut self) -> Vec<String> {
        let _ = self.client.simple_query("SELECT 1").await;
        let deadline = tokio::time::Instant::now() + Duration::from_millis(200);
        let mut payloads = Vec::new();
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            match tokio::time::timeout(remaining, self.rx.recv()).await {
                Ok(Some(n)) => payloads.push(format!("{}:{}", n.channel(), n.payload())),
                _ => break,
            }
        }
        payloads
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn aborted_commit_conflict_discards_pending_notify() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION abort_notify_items (id TEXT PRIMARY KEY, n BIGINT)")
        .await
        .expect("create collection");
    server
        .exec("INSERT INTO abort_notify_items (id, n) VALUES ('k', 1)")
        .await
        .expect("seed row");

    server
        .exec("CREATE USER abort_writer PASSWORD 'abort-writer-pw'")
        .await
        .expect("create user");
    server
        .exec("GRANT ROLE readwrite TO abort_writer")
        .await
        .expect("grant role");
    let (other, other_handle) = server
        .connect_as("abort_writer", "abort-writer-pw")
        .await
        .expect("second connection");

    let mut listener = NotifyListener::connect(server.pg_port).await;
    listener
        .client
        .simple_query("LISTEN abort_notify_ch")
        .await
        .expect("listen");

    // Start block on primary connection, queue a NOTIFY and read 'k'.
    server.exec("BEGIN").await.expect("begin 1");
    server
        .exec("NOTIFY abort_notify_ch, 'from_aborted_commit'")
        .await
        .expect("notify in conflicting txn");
    let _ = server
        .query_rows("SELECT n FROM abort_notify_items WHERE id = 'k'")
        .await
        .expect("read k");

    // Conflicting commit from second connection forces COMMIT below to abort with 40001.
    other
        .simple_query("UPDATE abort_notify_items SET n = 2 WHERE id = 'k'")
        .await
        .expect("concurrent update");

    server
        .exec("UPDATE abort_notify_items SET n = 3 WHERE id = 'k'")
        .await
        .expect("staged conflicting write");
    let commit_err = server
        .client
        .simple_query("COMMIT")
        .await
        .expect_err("conflicting commit must abort with 40001");
    assert_eq!(
        commit_err.as_db_error().map(|e| e.code().code()),
        Some("40001"),
        "expected 40001, got {commit_err:?}"
    );
    assert!(
        listener.collect().await.is_empty(),
        "aborted COMMIT must deliver no notifications"
    );

    // Next transaction commits cleanly and must NOT inherit the prior NOTIFY.
    server.exec("BEGIN").await.expect("begin 2");
    server
        .exec("NOTIFY abort_notify_ch, 'second_txn'")
        .await
        .expect("notify 2");
    server.exec("COMMIT").await.expect("commit 2");
    assert_eq!(
        listener.collect().await,
        vec!["abort_notify_ch:second_txn".to_string()]
    );

    drop(other);
    other_handle.abort();
}
