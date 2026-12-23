// SPDX-License-Identifier: BUSL-1.1

//! Row-level and column redaction policies inside a block: a CREATE and a DROP
//! see what earlier statements of the block did, and a limited role reads
//! under the policy that is in force after the block ends.

use crate::harness::TestServer;

const PASSWORD: &str = "block-recreate-policy-1";
const READER: &str = "rec_reader";

async fn run(server: &TestServer, statements: &[&str]) {
    for sql in statements {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

/// A server with two rows, and a user of role `readwrite`.
async fn start() -> TestServer {
    let server = TestServer::start().await;
    run(
        &server,
        &[
            "CREATE COLLECTION rec_docs (id TEXT PRIMARY KEY, owner TEXT, code TEXT) \
             WITH (engine='document_strict')",
            "INSERT INTO rec_docs (id, owner, code) VALUES ('r1', 'a', 'c1')",
            "INSERT INTO rec_docs (id, owner, code) VALUES ('r2', 'b', 'c2')",
            &format!("CREATE USER {READER} WITH PASSWORD '{PASSWORD}' ROLE readwrite"),
        ],
    )
    .await;
    server
}

/// The first column of `sql`, as the limited role reads it.
async fn read(server: &TestServer, sql: &str) -> Vec<String> {
    let (client, handle) = server
        .connect_as(READER, PASSWORD)
        .await
        .unwrap_or_else(|e| panic!("connect as {READER}: {e}"));
    let messages = client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    drop(client);
    handle.abort();
    messages
        .iter()
        .filter_map(|message| match message {
            tokio_postgres::SimpleQueryMessage::Row(row) => {
                Some(row.get(0).unwrap_or("").to_string())
            }
            _ => None,
        })
        .collect()
}

const IDS: &str = "SELECT id FROM rec_docs ORDER BY id";
const CODE: &str = "SELECT code FROM rec_docs WHERE id = 'r1'";

const RLS_A: &str = "CREATE RLS POLICY rec_p ON rec_docs FOR READ USING (owner = 'a')";
const RLS_B: &str = "CREATE RLS POLICY rec_p ON rec_docs FOR READ USING (owner = 'b')";
const RLS_DROP: &str = "DROP RLS POLICY rec_p ON rec_docs";

const MASK_A: &str =
    "CREATE REDACTION POLICY rec_m ON rec_docs FOR ROLE readwrite (code MASK 'one')";
const MASK_B: &str =
    "CREATE REDACTION POLICY rec_m ON rec_docs FOR ROLE readwrite (code MASK 'two')";
const MASK_DROP: &str = "DROP REDACTION POLICY ON rec_docs FOR ROLE readwrite";

/// Rejects a refused CREATE, the rows of the first predicate, and all rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_rls_policy_dropped_and_created_in_a_block_is_new() {
    let server = start().await;
    run(&server, &[RLS_A]).await;
    assert_eq!(read(&server, IDS).await, ["r1"]);
    run(&server, &["BEGIN", RLS_DROP, RLS_B, "COMMIT"]).await;
    assert_eq!(read(&server, IDS).await, ["r2"]);

    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path(dir).await;
    assert_eq!(read(&server, IDS).await, ["r2"], "after a restart");
}

/// Rejects a CREATE that `IF NOT EXISTS` skips because the dropped policy is
/// still committed. All rows are then read after COMMIT.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn if_not_exists_creates_an_rls_policy_the_block_dropped() {
    let server = start().await;
    run(
        &server,
        &[
            RLS_A,
            "BEGIN",
            RLS_DROP,
            "CREATE RLS POLICY IF NOT EXISTS rec_p ON rec_docs FOR READ USING (owner = 'b')",
            "COMMIT",
        ],
    )
    .await;
    assert_eq!(read(&server, IDS).await, ["r2"]);
}

/// Rejects a second CREATE that succeeds, and a block that changes the policy
/// in force after its ROLLBACK.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_create_of_an_rls_policy_in_a_block_is_refused() {
    let server = start().await;
    run(&server, &["BEGIN", RLS_A]).await;
    server.expect_error(RLS_B, "42710").await;
    run(&server, &["ROLLBACK", RLS_A, "BEGIN", RLS_DROP, RLS_B]).await;
    server.expect_error(RLS_A, "42710").await;
    run(&server, &["ROLLBACK"]).await;
    assert_eq!(read(&server, IDS).await, ["r1"]);
}

/// Rejects a DROP that misses the policy the block created, one that leaves
/// it, and one that removes the other policy of the collection.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_rls_policy_created_and_dropped_in_a_block_is_absent() {
    let server = start().await;
    run(
        &server,
        &[
            RLS_A,
            "BEGIN",
            "CREATE RLS POLICY rec_q ON rec_docs FOR READ USING (owner = 'b')",
            "DROP RLS POLICY rec_q ON rec_docs",
            "COMMIT",
        ],
    )
    .await;
    assert_eq!(read(&server, IDS).await, ["r1"]);
}

/// Rejects the rows of the second predicate, and all rows, after a ROLLBACK.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rollback_keeps_the_rls_policy_the_block_dropped() {
    let server = start().await;
    run(&server, &[RLS_A, "BEGIN", RLS_DROP, RLS_B, "ROLLBACK"]).await;
    assert_eq!(read(&server, IDS).await, ["r1"]);
}

/// Rejects a refused CREATE, the first mask, and the stored value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_redaction_policy_dropped_and_created_in_a_block_is_new() {
    let server = start().await;
    run(&server, &[MASK_A]).await;
    assert_eq!(read(&server, CODE).await, ["one"]);
    run(&server, &["BEGIN", MASK_DROP, MASK_B, "COMMIT"]).await;
    assert_eq!(read(&server, CODE).await, ["two"]);

    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path(dir).await;
    assert_eq!(read(&server, CODE).await, ["two"], "after a restart");
}

/// Rejects a second CREATE that succeeds, and a block that changes the policy
/// in force after its ROLLBACK.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_create_of_a_redaction_policy_in_a_block_is_refused() {
    let server = start().await;
    run(&server, &["BEGIN", MASK_A]).await;
    server.expect_error(MASK_B, "42710").await;
    run(&server, &["ROLLBACK", MASK_A, "BEGIN", MASK_DROP, MASK_B]).await;
    server.expect_error(MASK_A, "42710").await;
    run(&server, &["ROLLBACK"]).await;
    assert_eq!(read(&server, CODE).await, ["one"]);
}

/// Rejects a DROP that misses the policy the block created, one that leaves
/// it, and one that removes the policy of another role.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_redaction_policy_created_and_dropped_in_a_block_is_absent() {
    let server = start().await;
    run(
        &server,
        &[
            MASK_A,
            "BEGIN",
            "CREATE REDACTION POLICY rec_n ON rec_docs FOR ROLE readonly (code MASK 'two')",
            "DROP REDACTION POLICY ON rec_docs FOR ROLE readonly",
            "COMMIT",
        ],
    )
    .await;
    assert_eq!(read(&server, CODE).await, ["one"]);
    let shown = server
        .query_rows("SHOW REDACTION POLICIES")
        .await
        .expect("SHOW REDACTION POLICIES");
    let names: Vec<&str> = shown.iter().map(|row| row[0].as_str()).collect();
    assert_eq!(names, ["rec_m"]);
}

/// Rejects the second mask, and the stored value, after a ROLLBACK.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rollback_keeps_the_redaction_policy_the_block_dropped() {
    let server = start().await;
    run(&server, &[MASK_A, "BEGIN", MASK_DROP, MASK_B, "ROLLBACK"]).await;
    assert_eq!(read(&server, CODE).await, ["one"]);
}
