// SPDX-License-Identifier: BUSL-1.1

//! `ANALYZE` with no collection analyzes every active collection the user can
//! read, on every engine.
//!
//! Mutations: a router that matches `"ANALYZE "` answers a syntax error for
//! the bare form and for a line break after the keyword. A handler that keeps
//! only the first collection leaves `row_count` at 0 on the others.

use crate::harness::TestServer;

const PASSWORD: &str = "analyze-secret-51";

/// Collection, DDL and rows, one per engine.
const COLLECTIONS: [(&str, &str, &str, &str); 5] = [
    (
        "an_strict",
        "(id TEXT PRIMARY KEY, v BIGINT) WITH (engine='document_strict')",
        "(id, v) VALUES ('a', 1), ('b', 2)",
        "2",
    ),
    (
        "an_loose",
        "(id TEXT PRIMARY KEY, v BIGINT) WITH (engine='document_schemaless')",
        "(id, v) VALUES ('a', 1), ('b', 2), ('c', 3)",
        "3",
    ),
    (
        "an_col",
        "(id TEXT PRIMARY KEY, v BIGINT) WITH (engine='columnar')",
        "(id, v) VALUES ('a', 1)",
        "1",
    ),
    (
        "an_kv",
        "(key TEXT PRIMARY KEY, v BIGINT) WITH (engine='kv')",
        "(key, v) VALUES ('a', 1), ('b', 2)",
        "2",
    ),
    (
        "an_ts",
        "(ts BIGINT TIME_KEY, host TEXT, v BIGINT) WITH (engine='timeseries')",
        "(ts, host, v) VALUES (1000, 'h', 1), (2000, 'h', 2)",
        "2",
    ),
];

async fn exec(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

async fn create_all(server: &TestServer) {
    for (name, ddl, rows, _) in COLLECTIONS {
        exec(server, &format!("CREATE COLLECTION {name} {ddl}")).await;
        exec(server, &format!("INSERT INTO {name} {rows}")).await;
    }
}

async fn row_count(server: &TestServer, collection: &str) -> String {
    let rows = server
        .query_named_rows(&format!("SHOW STORAGE FOR {collection}"))
        .await
        .unwrap_or_else(|error| panic!("SHOW STORAGE FOR {collection}: {error}"));
    rows.first()
        .and_then(|row| row.get("row_count"))
        .cloned()
        .unwrap_or_else(|| panic!("no row_count for {collection}: {rows:?}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bare_analyze_covers_every_engine_and_skips_a_dropped_collection() {
    let server = TestServer::start().await;
    exec(&server, "ANALYZE").await;

    create_all(&server).await;
    exec(
        &server,
        "CREATE COLLECTION an_gone (id TEXT PRIMARY KEY) WITH (engine='document_strict')",
    )
    .await;
    exec(&server, "DROP COLLECTION an_gone").await;

    for (name, ..) in COLLECTIONS {
        assert_eq!(row_count(&server, name).await, "0", "{name} before ANALYZE");
    }
    exec(&server, "ANALYZE;").await;
    for (name, _, _, expected) in COLLECTIONS {
        assert_eq!(row_count(&server, name).await, expected, "{name}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn analyze_reads_its_target_after_any_white_space() {
    let server = TestServer::start().await;
    create_all(&server).await;

    exec(&server, "ANALYZE\nan_strict").await;
    assert_eq!(row_count(&server, "an_strict").await, "2");
    assert_eq!(
        row_count(&server, "an_loose").await,
        "0",
        "a named ANALYZE leaves every other collection"
    );
    exec(&server, "ANALYZE an_kv(v)").await;
    assert_eq!(row_count(&server, "an_kv").await, "2");

    for sql in [
        "ANALYZE (v)",
        "ANALYZE an_strict (v",
        "ANALYZE an_strict (v) x",
    ] {
        server.expect_error(sql, "SQLSTATE 42601").await;
    }
    server
        .expect_error("ANALYZE an_missing", "SQLSTATE 42P01")
        .await;
}

/// A handler that stops at the first refused collection leaves the granted
/// one at 0. A handler that hides every refusal reports success to a user who
/// can read nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bare_analyze_skips_a_collection_the_user_cannot_read() {
    let server = TestServer::start().await;
    create_all(&server).await;
    exec(&server, "CREATE ROLE an_role").await;
    exec(
        &server,
        &format!("CREATE USER an_user WITH PASSWORD '{PASSWORD}' ROLE an_role"),
    )
    .await;

    let (client, connection) = server
        .connect_as("an_user", PASSWORD)
        .await
        .expect("connect as an_user");
    let refusal = client
        .simple_query("ANALYZE")
        .await
        .expect_err("a user who can read nothing gets the refusal");
    assert_eq!(
        refusal.as_db_error().map(|error| error.code().code()),
        Some("42501"),
        "{refusal:?}"
    );

    exec(&server, "GRANT SELECT ON an_strict TO an_role").await;
    client
        .simple_query("ANALYZE")
        .await
        .unwrap_or_else(|error| panic!("ANALYZE with one grant: {error:?}"));
    assert_eq!(row_count(&server, "an_strict").await, "2");
    assert_eq!(
        row_count(&server, "an_loose").await,
        "0",
        "a refused collection keeps no statistics"
    );
    drop(client);
    connection.abort();
}
