// SPDX-License-Identifier: BUSL-1.1

//! A block that drops an object and creates the same name commits. The new
//! definition is the live one, and the server keeps applying DDL and starts
//! again.

use crate::harness::TestServer;

async fn run(server: &TestServer, statements: &[&str]) {
    for sql in statements {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

async fn rows(server: &TestServer, sql: &str) -> Vec<Vec<String>> {
    server
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// Create an object, then drop it and create it again with another definition
/// in one block. A DDL after the COMMIT proves the metadata log still applies.
async fn recreate(server: &TestServer, first: &str, drop: &str, second: &str) {
    run(
        server,
        &[
            first,
            "BEGIN",
            drop,
            second,
            "COMMIT",
            "CREATE COLLECTION recreated_later (id TEXT PRIMARY KEY)",
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_collection_dropped_and_created_in_a_block_is_new() {
    let server = TestServer::start().await;
    run(
        &server,
        &[
            "CREATE COLLECTION rec (id TEXT PRIMARY KEY, v INT) WITH (engine='document_strict')",
            "ALTER COLLECTION rec ADD COLUMN extra TEXT",
            "INSERT INTO rec (id, v) VALUES ('old', 1)",
            "BEGIN",
            "DROP COLLECTION rec",
            "CREATE COLLECTION rec (id TEXT PRIMARY KEY, w INT) WITH (engine='document_strict')",
            "ALTER COLLECTION rec ADD COLUMN z INT",
            "COMMIT",
            "CREATE COLLECTION rec_after (id TEXT PRIMARY KEY)",
            "INSERT INTO rec (id, w, z) VALUES ('new', 2, 3)",
        ],
    )
    .await;
    assert_eq!(
        rows(&server, "SELECT id, w, z FROM rec").await,
        [["new", "2", "3"]]
    );

    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path(dir).await;
    assert_eq!(
        rows(&server, "SELECT id, w, z FROM rec").await,
        [["new", "2", "3"]]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn if_not_exists_creates_a_collection_the_block_dropped() {
    let server = TestServer::start().await;
    run(
        &server,
        &[
            "CREATE COLLECTION rec (id TEXT PRIMARY KEY, v INT) WITH (engine='document_strict')",
            "BEGIN",
            "DROP COLLECTION rec",
            "CREATE COLLECTION IF NOT EXISTS rec (id TEXT PRIMARY KEY, w INT) \
             WITH (engine='document_strict')",
            "COMMIT",
            "INSERT INTO rec (id, w) VALUES ('new', 2)",
        ],
    )
    .await;
    assert_eq!(rows(&server, "SELECT id, w FROM rec").await, [["new", "2"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_function_dropped_and_created_in_a_block_is_new() {
    let server = TestServer::start().await;
    recreate(
        &server,
        "CREATE FUNCTION rec_fn(x INT) RETURNS INT AS SELECT x + 1",
        "DROP FUNCTION rec_fn",
        "CREATE FUNCTION rec_fn(x INT) RETURNS INT AS SELECT x + 10",
    )
    .await;
    assert_eq!(rows(&server, "SELECT rec_fn(1)").await, [["11"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_trigger_dropped_and_created_in_a_block_is_new() {
    let server = TestServer::start().await;
    run(
        &server,
        &[
            "CREATE COLLECTION rec_base (id INT PRIMARY KEY) WITH (engine='document_strict')",
            "CREATE COLLECTION rec_log (id INT PRIMARY KEY, tag TEXT) \
             WITH (engine='document_strict')",
        ],
    )
    .await;
    let create = |tag: &str| {
        format!(
            "CREATE TRIGGER rec_tr BEFORE INSERT ON rec_base FOR EACH ROW BEGIN \
             INSERT INTO rec_log (id, tag) VALUES (NEW.id, '{tag}'); END"
        )
    };
    recreate(
        &server,
        &create("first"),
        "DROP TRIGGER rec_tr ON rec_base",
        &create("second"),
    )
    .await;
    run(&server, &["INSERT INTO rec_base (id) VALUES (1)"]).await;
    assert_eq!(
        rows(&server, "SELECT id, tag FROM rec_log").await,
        [["1", "second"]]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_procedure_dropped_and_created_in_a_block_is_new() {
    let server = TestServer::start().await;
    run(
        &server,
        &["CREATE COLLECTION rec_out (id TEXT PRIMARY KEY) WITH (engine='document_strict')"],
    )
    .await;
    let create = |id: &str| {
        format!("CREATE PROCEDURE rec_pr() AS BEGIN INSERT INTO rec_out (id) VALUES ('{id}'); END")
    };
    recreate(
        &server,
        &create("first"),
        "DROP PROCEDURE rec_pr",
        &create("second"),
    )
    .await;
    run(&server, &["CALL rec_pr()"]).await;
    assert_eq!(rows(&server, "SELECT id FROM rec_out").await, [["second"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sequence_dropped_and_created_in_a_block_is_new() {
    let server = TestServer::start().await;
    recreate(
        &server,
        "CREATE SEQUENCE rec_sq START 5",
        "DROP SEQUENCE rec_sq",
        "CREATE SEQUENCE rec_sq START 50",
    )
    .await;
    assert_eq!(rows(&server, "SELECT nextval('rec_sq')").await, [["50"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_synonym_group_dropped_and_created_in_a_block_is_new() {
    let server = TestServer::start().await;
    recreate(
        &server,
        "CREATE SYNONYM GROUP rec_sg AS ('red', 'crimson')",
        "DROP SYNONYM GROUP rec_sg",
        "CREATE SYNONYM GROUP rec_sg AS ('red', 'scarlet')",
    )
    .await;
    let shown = rows(&server, "SHOW SYNONYM GROUPS").await;
    let text = format!("{shown:?}");
    assert!(
        text.contains("scarlet") && !text.contains("crimson"),
        "{text}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_continuous_aggregate_dropped_and_created_in_a_block_is_new() {
    let server = TestServer::start().await;
    run(
        &server,
        &["CREATE COLLECTION rec_ts (ts BIGINT TIME_KEY, v FLOAT) WITH (engine='timeseries')"],
    )
    .await;
    recreate(
        &server,
        "CREATE CONTINUOUS AGGREGATE rec_ca ON rec_ts BUCKET '1m' AGGREGATE SUM(v) AS s",
        "DROP CONTINUOUS AGGREGATE rec_ca",
        "CREATE CONTINUOUS AGGREGATE rec_ca ON rec_ts BUCKET '5m' AGGREGATE SUM(v) AS s",
    )
    .await;
    let shown = format!("{:?}", rows(&server, "SHOW CONTINUOUS AGGREGATES").await);
    assert!(shown.contains("5m") && !shown.contains("1m"), "{shown}");
}

/// A second CREATE of one name in a block is refused by the CREATE itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_create_in_a_block_is_refused() {
    let server = TestServer::start().await;
    for (create, code) in [
        ("CREATE SEQUENCE twice_sq", "42P07"),
        ("CREATE SYNONYM GROUP twice_sg AS ('a', 'b')", "42710"),
    ] {
        run(&server, &["BEGIN", create]).await;
        server.expect_error(create, code).await;
        run(&server, &["ROLLBACK"]).await;
    }
}
