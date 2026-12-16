// SPDX-License-Identifier: Apache-2.0

//! Pinned sessions: transactions, session settings and lost connections.

use std::sync::atomic::Ordering;

use nodedb_types::error::ErrorDetails;
use nodedb_types::protocol::OpCode;

use super::test_mock::*;
use super::*;
use crate::native::builder::ConnectionBuilder;

#[tokio::test]
async fn transaction_pins_single_connection_and_unpins_on_commit_and_rollback() {
    let (addr, srv) = spawn_mock_server("tok-1").await;
    let client = ConnectionBuilder::new(addr)
        .bearer_token("tok-1")
        .max_connections(2)
        .build()
        .expect("build");

    client.begin().await.expect("begin");
    assert_eq!(client.pool.idle_len(), 0);
    client.query("SELECT 1").await.expect("q1");
    client.query("SELECT 2").await.expect("q2");
    client.commit().await.expect("commit");
    assert_eq!(client.pool.idle_len(), 1);

    client.begin().await.expect("begin 2");
    assert_eq!(client.pool.idle_len(), 0);
    client.query("SELECT 3").await.expect("q3");
    client.rollback().await.expect("rollback");
    assert_eq!(client.pool.idle_len(), 1);

    let events: Vec<_> = srv
        .events
        .lock()
        .await
        .iter()
        .copied()
        .filter(|(_, op)| *op != OpCode::Ping)
        .collect();
    assert_eq!(events.len(), 7);
    let first_conn = events[0].0;
    assert!(events.iter().all(|(id, _)| *id == first_conn));
    assert_eq!(
        events.iter().map(|(_, op)| *op).collect::<Vec<_>>(),
        vec![
            OpCode::Begin,
            OpCode::Sql,
            OpCode::Sql,
            OpCode::Commit,
            OpCode::Begin,
            OpCode::Sql,
            OpCode::Rollback,
        ]
    );
}

#[tokio::test]
async fn set_parameter_pins_connection_across_show_and_transactions() {
    let (addr, srv) = spawn_mock_server("tok-1").await;
    let client = ConnectionBuilder::new(addr)
        .bearer_token("tok-1")
        .max_connections(2)
        .build()
        .expect("build");

    // Warm two idle connections in the pool.
    let c1 = client.pool.acquire().await.expect("c1");
    let c2 = client.pool.acquire().await.expect("c2");
    drop((c1, c2));
    assert_eq!(client.pool.idle_len(), 2);

    client.set_parameter("timezone", "UTC").await.expect("set");
    assert_eq!(client.pool.idle_len(), 1);
    assert_eq!(
        client.show_parameter("timezone").await.expect("show"),
        "UTC"
    );

    client.begin().await.expect("begin");
    client.query("SELECT 1").await.expect("sql");
    client.commit().await.expect("commit");
    assert_eq!(
        client
            .show_parameter("timezone")
            .await
            .expect("show after tx"),
        "UTC"
    );
    assert_eq!(client.pool.idle_len(), 1);

    let ops: Vec<_> = srv
        .events
        .lock()
        .await
        .iter()
        .copied()
        .filter(|(_, op)| *op != OpCode::Ping)
        .collect();
    assert_eq!(ops.len(), 6);
    let pinned_id = ops[0].0;
    assert!(ops.iter().all(|(id, _)| *id == pinned_id));
}

#[tokio::test]
async fn a_failed_commit_or_rollback_discards_its_connection() {
    let (addr, srv) = spawn_mock_server("tok-1").await;
    let client = ConnectionBuilder::new(addr)
        .bearer_token("tok-1")
        .max_connections(1)
        .build()
        .expect("build");

    client.begin().await.expect("begin 1");
    srv.fail_next_commit.store(true, Ordering::SeqCst);
    let err = client.commit().await.expect_err("commit error");
    assert!(matches!(err.details(), ErrorDetails::Storage { .. }));
    assert_eq!(
        client.pool.idle_len(),
        0,
        "a connection in an unknown transaction state went back to the pool"
    );
    client.query("SELECT 1").await.expect("post-commit query");

    client.begin().await.expect("begin 2");
    srv.fail_next_rollback.store(true, Ordering::SeqCst);
    let err = client.rollback().await.expect_err("rollback error");
    assert!(matches!(err.details(), ErrorDetails::Storage { .. }));
    client.query("SELECT 1").await.expect("post-rollback query");
}

#[tokio::test]
async fn sql_text_begin_and_commit_pin_like_the_methods() {
    let (addr, _srv) = spawn_mock_server("tok-1").await;
    let client = ConnectionBuilder::new(addr)
        .bearer_token("tok-1")
        .max_connections(2)
        .build()
        .expect("build");

    client.query("BEGIN").await.expect("begin");
    {
        let pinned = client.pinned.lock().await;
        assert!(pinned.in_tx, "BEGIN sent as SQL did not pin");
        assert!(pinned.conn.is_some());
    }
    client.query("SELECT 1").await.expect("q1");
    client.query("commit;").await.expect("commit");
    let pinned = client.pinned.lock().await;
    assert!(
        !pinned.in_tx,
        "COMMIT sent as SQL left the transaction open"
    );
    assert!(pinned.conn.is_none());
}

#[tokio::test]
async fn a_sql_commit_ends_a_transaction_begin_opened() {
    let (addr, _srv) = spawn_mock_server("tok-1").await;
    let client = ConnectionBuilder::new(addr)
        .bearer_token("tok-1")
        .max_connections(1)
        .build()
        .expect("build");

    client.begin().await.expect("begin");
    client.query("COMMIT").await.expect("commit");
    assert!(!client.pinned.lock().await.in_tx);
    assert_eq!(client.pool.idle_len(), 1);
}

#[tokio::test]
async fn session_settings_replay_on_the_next_connection() {
    let (addr, srv) = spawn_mock_server("tok-1").await;
    let client = ConnectionBuilder::new(addr)
        .bearer_token("tok-1")
        .max_connections(1)
        .build()
        .expect("build");

    client.set_parameter("search_path", "a").await.expect("set");
    client.query("SET timezone = 'UTC'").await.expect("set sql");
    srv.drop_next_sql.store(true, Ordering::SeqCst);
    client
        .query("SELECT 1")
        .await
        .expect_err("the pinned connection drops");
    client
        .query("SELECT 2")
        .await
        .expect("runs on a new connection");

    let events = srv.events.lock().await.clone();
    let last_conn = events.last().expect("events").0;
    let on_last: Vec<OpCode> = events
        .iter()
        .filter(|(id, op)| *id == last_conn && *op != OpCode::Ping)
        .map(|(_, op)| *op)
        .collect();
    assert_eq!(
        on_last,
        vec![OpCode::Set, OpCode::Sql, OpCode::Sql],
        "the new connection did not replay the settings first"
    );
}

#[tokio::test]
async fn reset_session_releases_the_pin() {
    let (addr, _srv) = spawn_mock_server("tok-1").await;
    let client = ConnectionBuilder::new(addr)
        .bearer_token("tok-1")
        .max_connections(1)
        .build()
        .expect("build");

    client.set_parameter("search_path", "a").await.expect("set");
    client.reset_session().await;
    {
        let pinned = client.pinned.lock().await;
        assert!(pinned.conn.is_none());
        assert!(pinned.settings.is_empty());
        assert!(!pinned.has_session_params);
    }
    // The permit is free again: one connection serves a new call.
    client.query("SELECT 1").await.expect("query after reset");
}

#[test]
fn session_statements_are_read_from_their_leading_words() {
    use SessionStatement as S;
    for (sql, want) in [
        ("BEGIN", Some(S::Begin)),
        ("  start transaction", Some(S::Begin)),
        ("COMMIT;", Some(S::Commit)),
        ("end", Some(S::Commit)),
        ("ROLLBACK", Some(S::Rollback)),
        ("ROLLBACK TO SAVEPOINT s", None),
        ("SET search_path = a", Some(S::Setting)),
        ("SET LOCAL x = 1", None),
        ("RESET ALL", Some(S::ResetAll)),
        ("RESET work_mem", Some(S::Setting)),
        ("SELECT 1", None),
        ("", None),
        ("-- note\nBEGIN", Some(S::Begin)),
        ("/* note */ SET x = 1", Some(S::Setting)),
        ("COMMIT AND CHAIN", Some(S::Chain)),
        ("rollback and chain", Some(S::Chain)),
        ("COMMIT AND NO CHAIN", Some(S::Commit)),
    ] {
        assert_eq!(SessionStatement::classify(sql).unwrap(), want, "{sql:?}");
    }
    for sql in [
        "SELECT 1; SET x = 1",
        "SET x = 1; INSERT INTO t VALUES (1)",
        "BEGIN; SELECT 1",
    ] {
        assert!(
            SessionStatement::classify(sql).is_err(),
            "{sql:?}: a session statement among others was accepted"
        );
    }
    assert_eq!(
        SessionStatement::classify("SELECT 1; SELECT 2").unwrap(),
        None
    );
}

#[tokio::test]
async fn the_trait_sql_path_pins_like_query() {
    use crate::traits::NodeDb;
    let (addr, _srv) = spawn_mock_server("tok-1").await;
    let client = ConnectionBuilder::new(addr)
        .bearer_token("tok-1")
        .max_connections(1)
        .build()
        .expect("build");

    NodeDb::execute_sql(&client, "BEGIN", &[])
        .await
        .expect("begin");
    assert!(
        client.pinned.lock().await.in_tx,
        "the trait path did not pin"
    );
    NodeDb::execute_sql(&client, "COMMIT", &[])
        .await
        .expect("commit");
    assert!(!client.pinned.lock().await.in_tx);
}

#[tokio::test]
async fn commit_and_chain_keeps_the_transaction_pinned() {
    let (addr, _srv) = spawn_mock_server("tok-1").await;
    let client = ConnectionBuilder::new(addr)
        .bearer_token("tok-1")
        .max_connections(1)
        .build()
        .expect("build");

    client.begin().await.expect("begin");
    client.query("COMMIT AND CHAIN").await.expect("chain");
    let pinned = client.pinned.lock().await;
    assert!(pinned.in_tx, "the chained transaction lost its pin");
    assert!(pinned.conn.is_some());
}

#[tokio::test]
async fn a_reset_inside_a_transaction_discards_the_connection_at_its_end() {
    let (addr, _srv) = spawn_mock_server("tok-1").await;
    let client = ConnectionBuilder::new(addr)
        .bearer_token("tok-1")
        .max_connections(1)
        .build()
        .expect("build");

    client.set_parameter("search_path", "a").await.expect("set");
    client.begin().await.expect("begin");
    client.reset_session().await;
    client.commit().await.expect("commit");
    assert_eq!(
        client.pool.idle_len(),
        0,
        "a connection that still carries settings went back to the pool"
    );
}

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

#[tokio::test]
async fn cancelled_pinned_rpc_discards_tainted_conn_and_marks_tx_lost() {
    let (addr, srv) = spawn_mock_server("tok-1").await;
    let client = ConnectionBuilder::new(addr)
        .bearer_token("tok-1")
        .max_connections(1)
        .build()
        .expect("build");

    client.begin().await.expect("begin");
    srv.stall_next_sql.store(true, Ordering::SeqCst);
    let timed_out = tokio::time::timeout(
        std::time::Duration::from_millis(20),
        client.query("SELECT 1"),
    )
    .await;
    assert!(timed_out.is_err(), "pinned query must time out");

    let lost_q = client
        .query("SELECT 2")
        .await
        .expect_err("lost tx refuses query");
    assert_eq!(lost_q.code(), ErrorCode::SYNC_CONNECTION_FAILED);
    let lost_commit = client.commit().await.expect_err("lost tx fails commit");
    assert_eq!(lost_commit.code(), ErrorCode::SYNC_CONNECTION_FAILED);

    assert_eq!(client.pool.idle_len(), 0);
    let res = client
        .query("SELECT 3")
        .await
        .expect("fresh conn after permit release");
    assert_eq!(res.rows[0][0].as_i64(), Some(1));
    assert_eq!(client.pool.idle_len(), 1);
}

#[tokio::test]
async fn connection_drop_inside_tx_discards_pinned_conn_and_fails_commit() {
    let (addr, srv) = spawn_mock_server("tok-1").await;
    let client = ConnectionBuilder::new(addr)
        .bearer_token("tok-1")
        .max_connections(1)
        .build()
        .expect("build");

    client.begin().await.expect("begin");
    srv.drop_next_sql.store(true, Ordering::SeqCst);
    let q_err = client
        .query("SELECT 1")
        .await
        .expect_err("tx must not retry silently");
    assert_eq!(q_err.code(), ErrorCode::SYNC_CONNECTION_FAILED);

    let commit_err = client
        .commit()
        .await
        .expect_err("commit after dropped tx fails");
    assert_eq!(commit_err.code(), ErrorCode::SYNC_CONNECTION_FAILED);
    assert_eq!(client.pool.idle_len(), 0);

    client.begin().await.expect("new begin");
    client.query("SELECT 2").await.expect("new sql");
    client.commit().await.expect("new commit");

    // After a loss every statement but BEGIN, COMMIT and ROLLBACK is refused,
    // and ROLLBACK clears it.
    client.begin().await.expect("third begin");
    srv.drop_next_sql.store(true, Ordering::SeqCst);
    client.query("SELECT 3").await.expect_err("dropped");
    client
        .query("SELECT 4")
        .await
        .expect_err("refused after the loss");
    client
        .set_parameter("k", "v")
        .await
        .expect_err("refused after the loss");
    client.rollback().await.expect("rollback clears the loss");
    client.begin().await.expect("fourth begin");
    client.query("SELECT 5").await.expect("sql after rollback");
    client.commit().await.expect("new commit");
    assert_eq!(client.pool.idle_len(), 1);
}
