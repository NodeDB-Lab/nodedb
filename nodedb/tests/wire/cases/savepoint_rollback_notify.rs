// SPDX-License-Identifier: BUSL-1.1

//! `ROLLBACK TO SAVEPOINT` must discard `NOTIFY` messages buffered after the
//! savepoint so only pre-savepoint notifications are delivered on `COMMIT`.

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
async fn rollback_to_savepoint_drops_later_notify_messages() {
    let server = TestServer::start().await;
    let mut listener = NotifyListener::connect(server.pg_port).await;
    listener
        .client
        .simple_query("LISTEN sp_notify_ch")
        .await
        .expect("listen");

    server.client.simple_query("BEGIN").await.expect("begin");
    server
        .client
        .simple_query("NOTIFY sp_notify_ch, 'kept'")
        .await
        .expect("notify before savepoint");
    server
        .client
        .simple_query("SAVEPOINT s1")
        .await
        .expect("savepoint s1");
    server
        .client
        .simple_query("NOTIFY sp_notify_ch, 'rolled_back'")
        .await
        .expect("notify after savepoint");
    server
        .client
        .simple_query("ROLLBACK TO SAVEPOINT s1")
        .await
        .expect("rollback to s1");
    server.client.simple_query("COMMIT").await.expect("commit");

    let got = listener.collect().await;
    assert_eq!(got, vec!["sp_notify_ch:kept"]);
}
