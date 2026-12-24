// SPDX-License-Identifier: BUSL-1.1

//! A transaction block whose first statement is a write the planner does not
//! plan: the `KV_*` functions, `TRANSFER`, and `GRAPH INSERT EDGE`.
//!
//! The block takes its snapshot at that statement. COMMIT answers `40001`
//! when another session committed a write of the same row after it, so no
//! acknowledged write is lost. Later reads of the block read at it.

use crate::harness::TestServer;

const PASSWORD: &str = "conflict-Pw-1!";

/// A second session, as another user.
async fn writer(server: &TestServer) -> (tokio_postgres::Client, tokio::task::JoinHandle<()>) {
    server
        .exec(&format!("CREATE USER conflict_b PASSWORD '{PASSWORD}'"))
        .await
        .expect("CREATE USER");
    server
        .exec("GRANT ROLE readwrite TO conflict_b")
        .await
        .expect("GRANT ROLE");
    server
        .connect_as("conflict_b", PASSWORD)
        .await
        .expect("second connection")
}

async fn exec(client: &tokio_postgres::Client, sql: &str) {
    client
        .simple_query(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
}

/// Column 0 of every row.
async fn column(client: &tokio_postgres::Client, sql: &str) -> Vec<String> {
    client
        .simple_query(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error:?}"))
        .into_iter()
        .filter_map(|message| match message {
            tokio_postgres::SimpleQueryMessage::Row(row) => {
                Some(row.get(0).unwrap_or_default().to_string())
            }
            _ => None,
        })
        .collect()
}

struct Case {
    name: &'static str,
    seed: &'static [&'static str],
    /// The only statement of session A's block.
    block: &'static str,
    /// Session B's autocommit write, after the block's statement.
    other: &'static str,
    read: &'static str,
    /// What `read` answers once B's write stands and A's block is refused.
    expect: &'static str,
}

const CASES: &[Case] = &[
    Case {
        name: "KV_INCR against KV_INCR",
        seed: &["SELECT KV_INCR('fk', 'a', 1)"],
        block: "SELECT KV_INCR('fk', 'a', 5)",
        other: "SELECT KV_INCR('fk', 'a', 1)",
        read: "SELECT n FROM fk WHERE key = 'a'",
        expect: "2",
    },
    Case {
        name: "KV_INCR of a key neither session has seen",
        seed: &[],
        block: "SELECT KV_INCR('fk', 'b', 5)",
        other: "SELECT KV_INCR('fk', 'b', 1)",
        read: "SELECT n FROM fk WHERE key = 'b'",
        expect: "1",
    },
    Case {
        name: "KV_DECR against a planned UPDATE",
        seed: &["SELECT KV_INCR('fk', 'c', 10)"],
        block: "SELECT KV_DECR('fk', 'c', 1)",
        other: "UPDATE fk SET n = 100 WHERE key = 'c'",
        read: "SELECT n FROM fk WHERE key = 'c'",
        expect: "100",
    },
    Case {
        name: "KV_GETSET",
        seed: &["INSERT INTO fv (key, value) VALUES ('a', 'x')"],
        block: "SELECT KV_GETSET('fv', 'a', 'A')",
        other: "SELECT KV_GETSET('fv', 'a', 'B')",
        read: "SELECT value FROM fv WHERE key = 'a'",
        expect: "B",
    },
    Case {
        name: "KV_CAS",
        seed: &["INSERT INTO fv (key, value) VALUES ('b', 'x')"],
        block: "SELECT KV_CAS('fv', 'b', 'x', 'A')",
        other: "SELECT KV_CAS('fv', 'b', 'x', 'B')",
        read: "SELECT value FROM fv WHERE key = 'b'",
        expect: "B",
    },
    Case {
        name: "TRANSFER",
        seed: &["INSERT INTO fk (key, n) VALUES ('from', 100), ('to', 0)"],
        block: "SELECT TRANSFER('fk', 'from', 'to', 'n', 10)",
        other: "UPDATE fk SET n = 40 WHERE key = 'from'",
        read: "SELECT n FROM fk WHERE key = 'from'",
        expect: "40",
    },
];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_that_starts_with_an_unplanned_write_refuses_a_lost_update() {
    let server = TestServer::start().await;
    let (b, handle) = writer(&server).await;
    let a = &server.client;
    exec(
        a,
        "CREATE COLLECTION fk (key TEXT PRIMARY KEY, n INT) WITH (engine='kv')",
    )
    .await;
    exec(
        a,
        "CREATE COLLECTION fv (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')",
    )
    .await;

    for case in CASES {
        for sql in case.seed {
            exec(a, sql).await;
        }
        exec(a, "BEGIN").await;
        exec(a, case.block).await;
        exec(&b, case.other).await;
        let error = a
            .simple_query("COMMIT")
            .await
            .expect_err(&format!("{}: COMMIT must not succeed", case.name));
        let code = error.as_db_error().map(|e| e.code().code().to_string());
        assert_eq!(code.as_deref(), Some("40001"), "{}: {error:?}", case.name);
        assert_eq!(column(&b, case.read).await, [case.expect], "{}", case.name);

        // The retry applies on top of the other session's write.
        if case.name.starts_with("KV_INCR") {
            exec(a, "BEGIN").await;
            exec(a, case.block).await;
            exec(a, "COMMIT").await;
            let sum = case.expect.parse::<i64>().expect("a number") + 5;
            assert_eq!(
                column(&b, case.read).await,
                [sum.to_string()],
                "{}",
                case.name
            );
        }
    }
    drop(b);
    handle.abort();
}

/// Writes of different rows still both commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unplanned_write_of_another_row_does_not_conflict() {
    let server = TestServer::start().await;
    let (b, handle) = writer(&server).await;
    let a = &server.client;
    exec(
        a,
        "CREATE COLLECTION fo (key TEXT PRIMARY KEY, n INT) WITH (engine='kv')",
    )
    .await;
    exec(a, "BEGIN").await;
    exec(a, "SELECT KV_INCR('fo', 'mine', 5)").await;
    exec(a, "SELECT KV_INCR('fo', 'mine', 5)").await;
    exec(&b, "SELECT KV_INCR('fo', 'theirs', 1)").await;
    exec(a, "COMMIT").await;
    assert_eq!(
        column(a, "SELECT n FROM fo WHERE key = 'mine'").await,
        ["10"]
    );
    drop(b);
    handle.abort();
}

/// A block that starts with an edge write or a KV function reads at that
/// statement's snapshot, not at its first planned read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_reads_at_the_snapshot_of_its_unplanned_first_statement() {
    let server = TestServer::start().await;
    let (b, handle) = writer(&server).await;
    let a = &server.client;
    for sql in [
        "CREATE COLLECTION fs_doc (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
        "CREATE COLLECTION fs_kv (key TEXT PRIMARY KEY, n INT) WITH (engine='kv')",
        "CREATE COLLECTION fs_node (id TEXT PRIMARY KEY) WITH (engine='document_strict')",
        "INSERT INTO fs_node (id) VALUES ('x'), ('y')",
    ] {
        exec(a, sql).await;
    }
    for (key, first) in [
        ("1", "SELECT KV_INCR('fs_kv', 'k', 1)"),
        (
            "2",
            "GRAPH INSERT EDGE IN 'fs_node' FROM 'x' TO 'y' TYPE 'knows'",
        ),
    ] {
        exec(a, "BEGIN").await;
        exec(a, first).await;
        exec(
            &b,
            &format!("INSERT INTO fs_doc (id, n) VALUES ('{key}', 1)"),
        )
        .await;
        let read = format!("SELECT id FROM fs_doc WHERE id = '{key}'");
        assert!(column(a, &read).await.is_empty(), "{first}");
        // The block read a row written after its snapshot, so it cannot commit.
        let refused = a.simple_query("COMMIT").await.expect_err(first);
        assert_eq!(
            refused.code(),
            Some(&tokio_postgres::error::SqlState::T_R_SERIALIZATION_FAILURE),
            "{first}: {refused:?}"
        );
        assert_eq!(column(a, &read).await, [key], "{first}");
    }
    drop(b);
    handle.abort();
}
