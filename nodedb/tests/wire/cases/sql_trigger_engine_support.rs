// SPDX-License-Identifier: BUSL-1.1

//! `CREATE TRIGGER` accepts the timings and execution modes the writes of its
//! target fire, and refuses the rest with `0A000`:
//!
//! - document collections: every timing and mode;
//! - columnar, timeseries, spatial and key-value collections, and the graph
//!   node-label stream: `AFTER` with `EXECUTION = ASYNC`;
//! - vector-primary collections and arrays: none.
//!
//! A name nothing has is refused with `42P01`. `CONVERT COLLECTION` refuses a
//! target engine that does not fire a trigger of the collection.

use std::time::Duration;

use crate::harness::TestServer;

/// Which triggers an engine's cell accepts.
#[derive(Clone, Copy)]
enum Accepts {
    Every,
    AfterAsync,
    Nothing,
}

/// Each collection or array with its engine, the triggers it accepts and its
/// DDL.
const TARGETS: [(&str, &str, Accepts, &str); 8] = [
    (
        "s_strict",
        "document_strict",
        Accepts::Every,
        "CREATE COLLECTION s_strict (id TEXT PRIMARY KEY, v INT) \
         WITH (engine='document_strict')",
    ),
    (
        "s_schemaless",
        "document_schemaless",
        Accepts::Every,
        "CREATE COLLECTION s_schemaless",
    ),
    (
        "s_columnar",
        "columnar",
        Accepts::AfterAsync,
        "CREATE COLLECTION s_columnar (id TEXT PRIMARY KEY, v INT) WITH (engine='columnar')",
    ),
    (
        "s_kv",
        "kv",
        Accepts::AfterAsync,
        "CREATE COLLECTION s_kv (key TEXT PRIMARY KEY, v INT) WITH (engine='kv')",
    ),
    (
        "s_timeseries",
        "timeseries",
        Accepts::AfterAsync,
        "CREATE COLLECTION s_timeseries COLUMNS (id TEXT, ts BIGINT TIME_KEY, v INT) \
         WITH (engine='timeseries')",
    ),
    (
        "s_spatial",
        "spatial",
        Accepts::AfterAsync,
        "CREATE COLLECTION s_spatial (id TEXT, location GEOMETRY SPATIAL_INDEX, name TEXT) \
         WITH (engine='spatial')",
    ),
    (
        "s_vector",
        "vector",
        Accepts::Nothing,
        "CREATE COLLECTION s_vector (id STRING PRIMARY KEY, vec VECTOR(3), owner STRING) \
         WITH (engine='vector', primary='vector', vector_field='vec', dim=3, \
               payload_indexes=['owner'])",
    ),
    (
        "s_array",
        "array",
        Accepts::Nothing,
        "CREATE ARRAY s_array DIMS (x INT64 [0..15]) ATTRS (v FLOAT64) TILE_EXTENTS (4)",
    ),
];

/// Each trigger form: a name, the header before `ON`, the option after `FOR
/// EACH ROW`, the execution mode it registers and how a refusal names it.
const FORMS: [(&str, &str, &str, &str, &str); 5] = [
    ("before", "BEFORE INSERT", "", "ASYNC", "BEFORE"),
    ("instead", "INSTEAD OF INSERT", "", "ASYNC", "INSTEAD OF"),
    (
        "sync",
        "AFTER INSERT",
        "WITH (EXECUTION = SYNC)",
        "SYNC",
        "AFTER with EXECUTION = SYNC",
    ),
    (
        "deferred",
        "AFTER INSERT",
        "WITH (EXECUTION = DEFERRED)",
        "DEFERRED",
        "AFTER with EXECUTION = DEFERRED",
    ),
    (
        "async",
        "AFTER INSERT",
        "WITH (EXECUTION = ASYNC)",
        "ASYNC",
        "AFTER with EXECUTION = ASYNC",
    ),
];

async fn exec(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// Run `sql`, which must fail with `sqlstate` and name every one of `parts`.
async fn refused(server: &TestServer, sql: &str, sqlstate: &str, parts: &[&str]) {
    let error = match server.exec(sql).await {
        Ok(()) => panic!("{sql}: the statement must be refused"),
        Err(error) => error,
    };
    assert!(
        error.contains(&format!("SQLSTATE {sqlstate}")),
        "{sql}: {error}"
    );
    for part in parts {
        assert!(error.contains(part), "{sql}: missing {part}: {error}");
    }
}

/// The name and execution mode of every registered trigger.
async fn registered(server: &TestServer) -> Vec<(String, String)> {
    let rows = server
        .query_named_rows("SHOW TRIGGERS")
        .await
        .unwrap_or_else(|e| panic!("SHOW TRIGGERS: {e}"));
    let mut listed: Vec<(String, String)> = rows
        .iter()
        .map(|row| (row["name"].clone(), row["execution"].clone()))
        .collect();
    listed.sort();
    listed
}

/// Every form on every engine either registers its mode or is refused with
/// `0A000`, naming the collection, the engine and the form.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_engine_accepts_the_triggers_its_writes_fire() {
    let server = TestServer::start().await;
    let mut expected = Vec::new();

    for (collection, engine, accepts, ddl) in TARGETS {
        exec(&server, ddl).await;
        for (form, header, option, mode, refused_as) in FORMS {
            let name = format!("t_{collection}_{form}");
            let sql = format!(
                "CREATE TRIGGER {name} {header} ON {collection} FOR EACH ROW {option} \
                 BEGIN RETURN NULL; END"
            );
            let accepted = match accepts {
                Accepts::Every => true,
                Accepts::AfterAsync => form == "async",
                Accepts::Nothing => false,
            };
            if accepted {
                exec(&server, &sql).await;
                expected.push((name, mode.to_string()));
            } else {
                refused(
                    &server,
                    &sql,
                    "0A000",
                    &[
                        &format!("'{collection}'"),
                        &format!("engine {engine}"),
                        refused_as,
                    ],
                )
                .await;
            }
        }
    }

    expected.sort();
    assert_eq!(registered(&server).await, expected);
}

/// A trigger on a name nothing has registers nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_trigger_on_a_missing_collection_is_undefined() {
    let server = TestServer::start().await;

    refused(
        &server,
        "CREATE TRIGGER orphan AFTER INSERT ON nowhere FOR EACH ROW BEGIN RETURN NULL; END",
        "42P01",
        &["'nowhere'"],
    )
    .await;
    assert!(registered(&server).await.is_empty());
}

/// A collection the same block created is known to `CREATE TRIGGER`, with its
/// engine.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_sees_the_engine_of_its_own_collection() {
    let server = TestServer::start().await;

    exec(&server, "BEGIN").await;
    exec(&server, "CREATE COLLECTION b_docs (id TEXT PRIMARY KEY)").await;
    exec(
        &server,
        "CREATE TRIGGER b_docs_before BEFORE INSERT ON b_docs FOR EACH ROW \
         BEGIN RETURN NULL; END",
    )
    .await;
    exec(&server, "COMMIT").await;

    exec(&server, "BEGIN").await;
    exec(
        &server,
        "CREATE COLLECTION b_kv (key TEXT PRIMARY KEY, v INT) WITH (engine='kv')",
    )
    .await;
    refused(
        &server,
        "CREATE TRIGGER b_kv_before BEFORE INSERT ON b_kv FOR EACH ROW BEGIN RETURN NULL; END",
        "0A000",
        &["'b_kv'", "engine kv"],
    )
    .await;
    exec(&server, "ROLLBACK").await;

    assert_eq!(
        registered(&server).await,
        vec![("b_docs_before".to_string(), "ASYNC".to_string())]
    );
}

/// A conversion to `kv` is refused while the collection has a trigger `kv`
/// does not fire, and runs once that trigger is dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_conversion_refuses_to_strand_a_trigger() {
    let server = TestServer::start().await;
    exec(
        &server,
        "CREATE COLLECTION c_docs (id TEXT PRIMARY KEY, v INT)",
    )
    .await;
    exec(
        &server,
        "CREATE TRIGGER c_keeps AFTER INSERT ON c_docs FOR EACH ROW BEGIN RETURN NULL; END",
    )
    .await;
    exec(
        &server,
        "CREATE TRIGGER c_lost BEFORE INSERT ON c_docs FOR EACH ROW BEGIN RETURN NULL; END",
    )
    .await;

    let convert = "CONVERT COLLECTION c_docs TO kv (id TEXT, v INT)";
    refused(&server, convert, "2BP01", &["'c_docs'", "c_lost (BEFORE)"]).await;

    exec(&server, "DROP TRIGGER c_lost ON c_docs").await;
    exec(&server, convert).await;
}

/// Node-label writes fire an `AFTER ... ASYNC` trigger on their stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_async_trigger_on_the_node_label_stream_fires() {
    let server = TestServer::start().await;
    exec(&server, "CREATE COLLECTION label_log").await;
    exec(
        &server,
        "CREATE TRIGGER on_label AFTER INSERT ON __graph_node_labels__ FOR EACH ROW \
         BEGIN INSERT INTO label_log (id) VALUES (NEW.id); END",
    )
    .await;

    exec(&server, "GRAPH LABEL 'alice' AS 'Person'").await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let ids = server
            .query_text("SELECT id FROM label_log")
            .await
            .unwrap_or_else(|e| panic!("read label_log: {e}"));
        if ids == ["alice"] {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "label_log never received alice: {ids:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}
