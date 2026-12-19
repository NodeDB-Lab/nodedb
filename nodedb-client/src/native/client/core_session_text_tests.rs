// SPDX-License-Identifier: Apache-2.0

//! Pinned sessions: statements sent as SQL text.

use std::sync::atomic::Ordering;

use super::test_mock::*;
use crate::native::builder::ConnectionBuilder;

#[tokio::test]
async fn reset_all_forgets_the_settings_and_releases_the_pin() {
    let (addr, _srv) = spawn_mock_server("tok-1").await;
    let client = ConnectionBuilder::new(addr)
        .bearer_token("tok-1")
        .max_connections(1)
        .build()
        .expect("build");

    client.query("SET search_path = a").await.expect("set");
    assert_eq!(client.pool.idle_len(), 0, "a setting pins the connection");
    client.query("RESET ALL").await.expect("reset all");
    {
        let pinned = client.pinned.lock().await;
        assert!(pinned.settings.is_empty());
        assert!(!pinned.has_session_params);
        assert!(pinned.conn.is_none());
    }
    assert_eq!(client.pool.idle_len(), 1, "the clean connection went back");

    client
        .query("RESET ALL")
        .await
        .expect("reset all, clean client");
    let pinned = client.pinned.lock().await;
    assert!(
        pinned.settings.is_empty(),
        "RESET ALL was recorded as a setting"
    );
    assert!(!pinned.has_session_params);
    assert!(pinned.conn.is_none(), "RESET ALL pinned a clean client");
}

#[tokio::test]
async fn a_discarded_connection_clears_the_discard_flag() {
    let (addr, srv) = spawn_mock_server("tok-1").await;
    let client = ConnectionBuilder::new(addr)
        .bearer_token("tok-1")
        .max_connections(1)
        .build()
        .expect("build");

    client.set_parameter("search_path", "a").await.expect("set");
    client.begin().await.expect("begin");
    client.reset_session().await;
    srv.fail_next_commit.store(true, Ordering::SeqCst);
    client.commit().await.expect_err("commit error");
    assert!(
        !client.pinned.lock().await.discard_on_release,
        "the flag outlived the connection it described"
    );

    client.begin().await.expect("begin on a fresh connection");
    client.commit().await.expect("commit");
    assert_eq!(
        client.pool.idle_len(),
        1,
        "a healthy connection was discarded for a flag of an earlier one"
    );
}

#[tokio::test]
async fn a_rollback_to_a_savepoint_keeps_the_transaction_pinned() {
    let (addr, _srv) = spawn_mock_server("tok-1").await;
    let client = ConnectionBuilder::new(addr)
        .bearer_token("tok-1")
        .max_connections(1)
        .build()
        .expect("build");

    client.query("BEGIN").await.expect("begin");
    client
        .query("ROLLBACK WORK TO SAVEPOINT s")
        .await
        .expect("rollback to");
    assert!(
        client.pinned.lock().await.in_tx,
        "the transaction was unpinned"
    );
    client
        .query("/* note; COMMIT */ SELECT 1")
        .await
        .expect("a comment is no commit");
    assert!(
        client.pinned.lock().await.in_tx,
        "a comment ended the transaction"
    );
    client.query("COMMIT").await.expect("commit");
    assert!(!client.pinned.lock().await.in_tx);
    assert_eq!(client.pool.idle_len(), 1);
}
