// SPDX-License-Identifier: BUSL-1.1

//! End-to-end wire tests for `CrdtOp::DocDeleteMany`:
//! multi-key `DELETE FROM <crdt> WHERE id IN (...)` in autocommit (including
//! `RETURNING`, RLS read policy, and atomic failable `RETURNING` via Calvin)
//! and inside `BEGIN ... COMMIT` / `ROLLBACK` (RYOW visibility + tag).

use tokio_postgres::SimpleQueryMessage;

use crate::harness::TestServer;
use crate::harness::raw_pgwire::{RawPgConn, command_tags};

const PASSWORD: &str = "crdt-delete-many-pw-91";

async fn exec(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn ids(server: &TestServer, collection: &str) -> Vec<String> {
    let mut rows: Vec<String> = server
        .query_rows(&format!("SELECT id FROM {collection}"))
        .await
        .unwrap_or_else(|e| panic!("read {collection}: {e}"))
        .into_iter()
        .map(|row| row.join(","))
        .collect();
    rows.sort();
    rows
}

async fn seed_crdt_three(server: &TestServer, collection: &str) {
    exec(
        server,
        &format!("CREATE COLLECTION {collection} (id TEXT PRIMARY KEY, n INT) WITH (crdt='true')"),
    )
    .await;
    exec(
        server,
        &format!("INSERT INTO {collection} (id, n) VALUES ('a', 1), ('b', 2), ('c', 3)"),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn autocommit_delete_many_with_returning_and_missing_keys() {
    let server = TestServer::start().await;
    seed_crdt_three(&server, "crdt_dm_ret").await;

    let mut returned: Vec<String> = server
        .query_rows("DELETE FROM crdt_dm_ret WHERE id IN ('a', 'b', 'ghost') RETURNING id")
        .await
        .expect("DELETE RETURNING id")
        .into_iter()
        .map(|row| row.join(","))
        .collect();
    returned.sort();
    assert_eq!(returned, ["a", "b"]);
    assert_eq!(ids(&server, "crdt_dm_ret").await, ["c"]);

    // Repeating the delete over missing/already-removed keys reports `DELETE 0`.
    let mut conn = RawPgConn::connect(server.pg_port, "nodedb", "default").await;
    let msgs = conn
        .simple_query("DELETE FROM crdt_dm_ret WHERE id IN ('a', 'missing')")
        .await;
    assert_eq!(command_tags(&msgs), vec!["DELETE 0".to_string()]);
    assert_eq!(ids(&server, "crdt_dm_ret").await, ["c"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn read_policy_filters_returning_rows_while_deleting_all_targets() {
    let server = TestServer::start().await;
    exec(
        &server,
        "CREATE COLLECTION crdt_dm_rls (id TEXT PRIMARY KEY, owner TEXT) WITH (crdt='true')",
    )
    .await;
    let user = "crdt_dm_reader";
    for (id, owner) in [("m1", user), ("m2", user), ("t1", "alice")] {
        exec(
            &server,
            &format!("INSERT INTO crdt_dm_rls (id, owner) VALUES ('{id}', '{owner}')"),
        )
        .await;
    }
    exec(
        &server,
        &format!("CREATE USER {user} PASSWORD '{PASSWORD}'"),
    )
    .await;
    exec(&server, &format!("GRANT ROLE readwrite TO {user}")).await;
    exec(
        &server,
        "CREATE RLS POLICY crdt_dm_read_owner ON crdt_dm_rls FOR READ \
         USING (owner = $auth.username)",
    )
    .await;

    let (client, handle) = server
        .connect_as(user, PASSWORD)
        .await
        .expect("connect as user");
    let msgs = client
        .simple_query("DELETE FROM crdt_dm_rls WHERE id IN ('m1', 't1') RETURNING id")
        .await
        .expect("DELETE RETURNING id under read RLS");
    let mut shown: Vec<String> = msgs
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some(r.get(0).unwrap_or("").to_string()),
            _ => None,
        })
        .collect();
    drop(client);
    handle.abort();
    shown.sort();

    assert_eq!(shown, ["m1"], "RLS read policy hides t1 from RETURNING");
    assert_eq!(
        ids(&server, "crdt_dm_rls").await,
        ["m2"],
        "both m1 and t1 must be deleted"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calvin_failable_returning_rolls_back_atomically_or_returns_before_images() {
    let server = TestServer::start().await;
    seed_crdt_three(&server, "crdt_dm_calc").await;

    // Division by zero on row 'a' (`1 - 1`) routes through Calvin and aborts whole:
    // neither 'a' nor 'b' leaves the collection.
    let err = server
        .exec("DELETE FROM crdt_dm_calc WHERE id IN ('a', 'b') RETURNING 10 / (n - 1)")
        .await;
    assert!(err.is_err(), "failing RETURNING expression must refuse");
    assert_eq!(ids(&server, "crdt_dm_calc").await, ["a", "b", "c"]);

    // Succeeding computed RETURNING commits via Calvin and returns both rows.
    let mut rows: Vec<Vec<String>> = server
        .query_rows("DELETE FROM crdt_dm_calc WHERE id IN ('a', 'b') RETURNING id, 10 / n")
        .await
        .expect("computed RETURNING on DocDeleteMany")
        .into_iter()
        .collect();
    rows.sort_by(|left, right| left[0].cmp(&right[0]));
    assert_eq!(
        rows,
        vec![
            vec!["a".to_string(), "10".to_string()],
            vec!["b".to_string(), "5".to_string()],
        ]
    );
    assert_eq!(ids(&server, "crdt_dm_calc").await, ["c"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_transaction_delete_many_supports_ryow_rollback_and_commit() {
    let server = TestServer::start().await;
    exec(
        &server,
        "CREATE COLLECTION crdt_dm_txn (id TEXT PRIMARY KEY, n INT) WITH (crdt='true')",
    )
    .await;
    exec(
        &server,
        "INSERT INTO crdt_dm_txn (id, n) VALUES ('a', 1), ('b', 2), ('c', 3), ('d', 4)",
    )
    .await;

    exec(
        &server,
        "CREATE USER crdt_dm_iso WITH PASSWORD 'x' ROLE readwrite",
    )
    .await;
    let (other, other_handle) = server.connect_as("crdt_dm_iso", "x").await.unwrap();

    // 1. Staged RYOW + isolation + ROLLBACK preserves every row.
    server.exec("BEGIN").await.unwrap();
    let del_messages = server
        .client
        .simple_query("DELETE FROM crdt_dm_txn WHERE id IN ('a', 'b', 'ghost')")
        .await
        .expect("in-txn DELETE IN");
    let count = del_messages.iter().find_map(|m| match m {
        SimpleQueryMessage::CommandComplete(n) => Some(*n),
        _ => None,
    });
    assert_eq!(count, Some(2));
    assert_eq!(ids(&server, "crdt_dm_txn").await, ["c", "d"]);
    assert!(
        server
            .query_rows("SELECT n FROM crdt_dm_txn WHERE id = 'a'")
            .await
            .unwrap()
            .is_empty()
    );

    // Separate connection still sees all 4 rows before COMMIT.
    let other_count = other
        .simple_query("SELECT id FROM crdt_dm_txn")
        .await
        .unwrap()
        .iter()
        .filter(|m| matches!(m, SimpleQueryMessage::Row(_)))
        .count();
    assert_eq!(other_count, 4);
    server.exec("ROLLBACK").await.unwrap();
    assert_eq!(ids(&server, "crdt_dm_txn").await, ["a", "b", "c", "d"]);

    // 2. Tag check + COMMIT persists the batch delete.
    let mut conn = RawPgConn::connect(server.pg_port, "nodedb", "default").await;
    let msgs = conn
        .simple_query(
            "BEGIN; \
             DELETE FROM crdt_dm_txn WHERE id IN ('a', 'b'); \
             DELETE FROM crdt_dm_txn WHERE id IN ('a', 'ghost'); \
             COMMIT",
        )
        .await;
    assert_eq!(
        command_tags(&msgs),
        vec![
            "BEGIN".to_string(),
            "DELETE 2".to_string(),
            "DELETE 0".to_string(),
            "COMMIT".to_string(),
        ]
    );
    assert_eq!(ids(&server, "crdt_dm_txn").await, ["c", "d"]);

    drop(other);
    other_handle.abort();
}
