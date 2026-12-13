// SPDX-License-Identifier: BUSL-1.1

//! Concurrent governed UPDATEs of one row on each engine and statement form.
//! Each acknowledged update must add one to the counter, whether the write
//! runs alone, as a predicate, over several rows, or inside a transaction.

use crate::harness::TestServer;

const PASSWORD: &str = "Pw0rd-Pw0rd-1";
const WRITERS: usize = 4;
const UPDATES: usize = 20;

struct Case {
    ddl: &'static str,
    seed: &'static str,
    stmt: &'static str,
    read: &'static str,
    in_txn: bool,
    /// Rows the update touches; the read sums their counters.
    rows: usize,
}

async fn race(case: Case) {
    let server = TestServer::start().await;
    let user = "gp_writer";
    server.exec(case.ddl).await.expect("create");
    server.exec(case.seed).await.expect("seed");
    server
        .exec(&format!("CREATE USER {user} PASSWORD '{PASSWORD}'"))
        .await
        .expect("create user");
    server
        .exec(&format!("GRANT ROLE readwrite TO {user}"))
        .await
        .expect("grant");
    server
        .exec(
            "CREATE RLS POLICY gp_owner ON gp_t FOR WRITE \
             USING (owner = $auth.username)",
        )
        .await
        .expect("policy");
    let mut tasks = Vec::new();
    for _ in 0..WRITERS {
        let (client, handle) = server.connect_as(user, PASSWORD).await.expect("connect");
        let stmt = case.stmt;
        let in_txn = case.in_txn;
        tasks.push(tokio::spawn(async move {
            let mut acked = 0usize;
            for _ in 0..UPDATES {
                if in_txn {
                    if client.simple_query("BEGIN").await.is_err() {
                        continue;
                    }
                    let a = client.simple_query(stmt).await.is_ok();
                    let b = a && client.simple_query("COMMIT").await.is_ok();
                    if b {
                        acked += 1;
                    } else {
                        let _ = client.simple_query("ROLLBACK").await;
                    }
                } else if client.simple_query(stmt).await.is_ok() {
                    acked += 1;
                }
            }
            handle.abort();
            acked
        }));
    }
    let mut acked = 0usize;
    for t in tasks {
        acked += t.await.expect("task");
    }
    let rows = server.query_text(case.read).await.expect("read");
    assert_eq!(
        rows,
        vec![(acked * case.rows).to_string()],
        "acknowledged updates must all land"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn document_strict() {
    race(Case {
        ddl: "CREATE COLLECTION gp_t (id INT PRIMARY KEY, n INT, owner TEXT) WITH (engine='document_strict')",
        seed: "INSERT INTO gp_t (id, n, owner) VALUES (1, 0, 'gp_writer')",
        stmt: "UPDATE gp_t SET n = n + 1 WHERE id = 1",
        read: "SELECT n FROM gp_t WHERE id = 1",
        in_txn: false,
        rows: 1,
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_update() {
    race(Case {
        ddl: "CREATE COLLECTION gp_t (id TEXT PRIMARY KEY, owner TEXT, n INT) WITH (engine='kv')",
        seed: "INSERT INTO gp_t (id, owner, n) VALUES ('1', 'gp_writer', 0)",
        stmt: "UPDATE gp_t SET n = n + 1 WHERE id = '1'",
        read: "SELECT n FROM gp_t WHERE id = '1'",
        in_txn: false,
        rows: 1,
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_predicate() {
    race(Case {
        ddl: "CREATE COLLECTION gp_t (id INT PRIMARY KEY, n INT, owner TEXT) WITH (engine='columnar')",
        seed: "INSERT INTO gp_t (id, n, owner) VALUES (1, 0, 'gp_writer')",
        stmt: "UPDATE gp_t SET n = n + 1 WHERE owner = 'gp_writer'",
        read: "SELECT n FROM gp_t WHERE id = 1",
        in_txn: false,
        rows: 1,
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_txn() {
    race(Case {
        ddl: "CREATE COLLECTION gp_t (id INT PRIMARY KEY, n INT, owner TEXT) WITH (engine='columnar')",
        seed: "INSERT INTO gp_t (id, n, owner) VALUES (1, 0, 'gp_writer')",
        stmt: "UPDATE gp_t SET n = n + 1 WHERE id = 1",
        read: "SELECT n FROM gp_t WHERE id = 1",
        in_txn: true,
        rows: 1,
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vector_primary() {
    race(Case {
        ddl: "CREATE COLLECTION gp_t (id STRING PRIMARY KEY, vec VECTOR(3), owner STRING, n BIGINT) WITH (engine='vector', primary='vector', vector_field='vec', dim=3)",
        seed: "INSERT INTO gp_t (id, vec, owner, n) VALUES ('1', ARRAY[0.1,0.2,0.3], 'gp_writer', 0)",
        stmt: "UPDATE gp_t SET n = n + 1 WHERE id = '1'",
        read: "SELECT n FROM gp_t WHERE id = '1'",
        in_txn: false,
        rows: 1,
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_predicate_over_several_rows() {
    race(Case {
        ddl: "CREATE COLLECTION gp_t (id INT PRIMARY KEY, n INT, owner TEXT) WITH (engine='columnar')",
        seed: "INSERT INTO gp_t (id, n, owner) VALUES (1, 0, 'gp_writer'), (2, 0, 'gp_writer'), (3, 0, 'gp_writer')",
        stmt: "UPDATE gp_t SET n = n + 1 WHERE owner = 'gp_writer'",
        read: "SELECT SUM(n) FROM gp_t",
        in_txn: false,
        rows: 3,
    })
    .await;
}

/// A governed DELETE races governed UPDATEs of the same row. Once the delete
/// is acknowledged, no update may bring the row back.
async fn delete_wins(
    ddl: &'static str,
    seed: &'static str,
    update: &'static str,
    delete: &'static str,
    read: &'static str,
) {
    let server = TestServer::start().await;
    let user = "gp_writer";
    server.exec(ddl).await.expect("create");
    server.exec(seed).await.expect("seed");
    server
        .exec(&format!("CREATE USER {user} PASSWORD '{PASSWORD}'"))
        .await
        .expect("create user");
    server
        .exec(&format!("GRANT ROLE readwrite TO {user}"))
        .await
        .expect("grant");
    server
        .exec(
            "CREATE RLS POLICY gp_owner ON gp_t FOR WRITE \
             USING (owner = $auth.username)",
        )
        .await
        .expect("policy");
    let mut tasks = Vec::new();
    for _ in 0..WRITERS {
        let (client, handle) = server.connect_as(user, PASSWORD).await.expect("connect");
        tasks.push(tokio::spawn(async move {
            for _ in 0..UPDATES {
                let _ = client.simple_query(update).await;
            }
            handle.abort();
        }));
    }
    let (client, handle) = server.connect_as(user, PASSWORD).await.expect("connect");
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    // A delete that meets a concurrent write answers 40001 and asks for a
    // retry. It must be acknowledged within a bounded number of tries.
    let mut acknowledged = false;
    let mut refusal = None;
    for _ in 0..50 {
        match client.simple_query(delete).await {
            Ok(_) => {
                acknowledged = true;
                break;
            }
            Err(e) => {
                let retryable = e.as_db_error().is_some_and(|d| d.code().code() == "40001");
                if !retryable {
                    refusal = Some(e.to_string());
                    break;
                }
            }
        }
    }
    handle.abort();
    assert!(
        refusal.is_none(),
        "delete refused with a non-retryable error: {refusal:?}"
    );
    assert!(acknowledged, "delete was never acknowledged");
    for t in tasks {
        t.await.expect("task");
    }
    let rows = server.query_text(read).await.expect("read");
    assert!(rows.is_empty(), "a deleted row came back: {rows:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_delete_wins_over_updates() {
    delete_wins(
        "CREATE COLLECTION gp_t (id INT PRIMARY KEY, n INT, owner TEXT) WITH (engine='columnar')",
        "INSERT INTO gp_t (id, n, owner) VALUES (1, 0, 'gp_writer')",
        "UPDATE gp_t SET n = n + 1 WHERE id = 1",
        "DELETE FROM gp_t WHERE id = 1",
        "SELECT n FROM gp_t WHERE id = 1",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn document_delete_wins_over_updates() {
    delete_wins(
        "CREATE COLLECTION gp_t (id INT PRIMARY KEY, n INT, owner TEXT) WITH (engine='document_strict')",
        "INSERT INTO gp_t (id, n, owner) VALUES (1, 0, 'gp_writer')",
        "UPDATE gp_t SET n = n + 1 WHERE id = 1",
        "DELETE FROM gp_t WHERE id = 1",
        "SELECT n FROM gp_t WHERE id = 1",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_delete_wins_over_updates() {
    delete_wins(
        "CREATE COLLECTION gp_t (id TEXT PRIMARY KEY, owner TEXT, n INT) WITH (engine='kv')",
        "INSERT INTO gp_t (id, owner, n) VALUES ('1', 'gp_writer', 0)",
        "UPDATE gp_t SET n = n + 1 WHERE id = '1'",
        "DELETE FROM gp_t WHERE id = '1'",
        "SELECT n FROM gp_t WHERE id = '1'",
    )
    .await;
}
