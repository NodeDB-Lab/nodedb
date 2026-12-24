// SPDX-License-Identifier: BUSL-1.1

//! `WITH RECURSIVE` reads each engine that stores rows.
//!
//! Each collection holds the chain a, b, c under 'root', and z under 'none'.
//! A recursion that reads the document store alone returns no row on the
//! other engines. Mutation: read `sparse` instead of `join_side_rows` in the
//! recursive handler.

use tokio_postgres::types::Type;

use crate::harness::TestServer;

const PASSWORD: &str = "recursive-secret-42";

async fn run(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn ids(server: &TestServer, sql: &str) -> Vec<String> {
    let mut ids = server
        .query_text(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    ids.sort();
    ids
}

fn create_statement(engine: &str) -> String {
    match engine {
        "document_schemaless" => "CREATE COLLECTION t".into(),
        "timeseries" => "CREATE COLLECTION t (id TEXT, ts BIGINT TIME_KEY, parent TEXT) \
                         WITH (engine='timeseries')"
            .into(),
        "spatial" => {
            "CREATE COLLECTION t (id TEXT PRIMARY KEY, geom GEOMETRY SPATIAL_INDEX, parent TEXT) \
             WITH (engine='spatial')"
                .into()
        }
        "vector" => "CREATE COLLECTION t (id TEXT PRIMARY KEY, vec VECTOR(3), parent TEXT) \
                     WITH (engine='vector', primary='vector', vector_field='vec', dim=3)"
            .into(),
        other => format!(
            "CREATE COLLECTION t (id TEXT PRIMARY KEY, parent TEXT) WITH (engine='{other}')"
        ),
    }
}

fn insert_statement(engine: &str, i: usize, id: &str, parent: &str) -> String {
    match engine {
        "timeseries" => format!(
            "INSERT INTO t (id, ts, parent) VALUES ('{id}', {}, '{parent}')",
            1000 + i
        ),
        "spatial" => {
            format!("INSERT INTO t (id, geom, parent) VALUES ('{id}', ST_Point(1,1), '{parent}')")
        }
        "vector" => format!(
            "INSERT INTO t (id, vec, parent) VALUES ('{id}', ARRAY[1.0,0.0,0.0], '{parent}')"
        ),
        _ => format!("INSERT INTO t (id, parent) VALUES ('{id}', '{parent}')"),
    }
}

async fn seeded(engine: &str) -> TestServer {
    let server = TestServer::start().await;
    run(&server, &create_statement(engine)).await;
    for (i, (id, parent)) in [("a", "root"), ("b", "a"), ("c", "b"), ("z", "none")]
        .into_iter()
        .enumerate()
    {
        run(&server, &insert_statement(engine, i, id, parent)).await;
    }
    server
}

fn walk(anchor: &str) -> String {
    format!(
        "WITH RECURSIVE r AS (SELECT id, parent FROM t WHERE {anchor} \
         UNION ALL SELECT c.id, c.parent FROM t c JOIN r ON c.parent = r.id) SELECT id FROM r"
    )
}

async fn check_engine(engine: &str) {
    let server = seeded(engine).await;
    for anchor in ["parent = 'root'", "id = 'a'", "id IN ('a')"] {
        let sql = walk(anchor);
        assert_eq!(ids(&server, &sql).await, ["a", "b", "c"], "{engine}: {sql}");
    }

    // A transaction reads the row it staged, and a rollback takes it back.
    // Mutation: leave `input` empty in a transaction.
    run(&server, "BEGIN").await;
    run(&server, &insert_statement(engine, 9, "d", "c")).await;
    let sql = walk("parent = 'root'");
    assert_eq!(
        ids(&server, &sql).await,
        ["a", "b", "c", "d"],
        "{engine}: staged"
    );
    run(&server, "ROLLBACK").await;
    assert_eq!(
        ids(&server, &sql).await,
        ["a", "b", "c"],
        "{engine}: after rollback"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recursion_reads_a_strict_collection() {
    check_engine("document_strict").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recursion_reads_a_schemaless_collection() {
    check_engine("document_schemaless").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recursion_reads_a_columnar_collection() {
    check_engine("columnar").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recursion_reads_a_kv_collection() {
    check_engine("kv").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recursion_reads_a_timeseries_collection() {
    check_engine("timeseries").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recursion_reads_a_spatial_collection() {
    check_engine("spatial").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recursion_reads_a_vector_collection() {
    check_engine("vector").await;
}

/// A schemaless collection that also holds edges is read as rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recursion_reads_a_graph_collection() {
    let server = seeded("document_schemaless").await;
    run(&server, "GRAPH INSERT EDGE IN 't' FROM 'a' TO 'b' TYPE 'k'").await;
    assert_eq!(
        ids(&server, &walk("parent = 'root'")).await,
        ["a", "b", "c"]
    );
}

/// An array has no row scan, so the anchor over one is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recursion_over_an_array_is_refused() {
    let server = TestServer::start().await;
    run(
        &server,
        "CREATE ARRAY ar DIMS (k INT64 [0..9]) ATTRS (parent INT64) TILE_EXTENTS (10)",
    )
    .await;
    let sql = "WITH RECURSIVE r AS (SELECT k, parent FROM ar WHERE parent = 0 \
               UNION ALL SELECT c.k, c.parent FROM ar c JOIN r ON c.parent = r.k) SELECT k FROM r";
    let refused = server.query_text(sql).await;
    assert!(refused.is_err(), "{refused:?}");
}

/// An anchor predicate on an indexed column finds its row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_indexed_anchor_finds_its_row() {
    let server = seeded("document_strict").await;
    run(&server, "CREATE INDEX ON t(parent)").await;
    assert_eq!(
        ids(&server, &walk("parent = 'root'")).await,
        ["a", "b", "c"]
    );
}

/// The extended protocol binds the anchor's parameter, and HTTP answers the
/// same rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_other_routes_read_the_same_rows() {
    let server = seeded("columnar").await;
    let statement = server
        .client
        .prepare_typed(&walk("parent = $1"), &[Type::TEXT])
        .await
        .expect("prepare");
    let mut ids: Vec<String> = server
        .client
        .query(&statement, &[&"root"])
        .await
        .expect("query")
        .iter()
        .map(|row| row.get(0))
        .collect();
    ids.sort();
    assert_eq!(ids, ["a", "b", "c"]);

    let (status, body) = server.http_query(&walk("parent = 'root'")).await;
    assert_eq!(status, 200, "{body}");
    for id in ["\"a\"", "\"b\"", "\"c\""] {
        assert!(body.contains(id), "{id} is missing: {body}");
    }
    assert!(!body.contains("\"z\""), "{body}");
}

/// A read policy hides a row from the walk and from what the row leads to.
/// Wrong value: a, b, c, d for the reader.
/// Mutation: pass an empty policy to `join_side_rows`.
async fn check_policy(engine: &str) {
    let server = seeded(engine).await;
    run(&server, &insert_statement(engine, 8, "d", "c")).await;
    for sql in [
        &format!("CREATE USER walker PASSWORD '{PASSWORD}'"),
        "GRANT ROLE readwrite TO walker",
        "CREATE RLS POLICY hide_c ON t FOR READ USING (id <> 'c')",
    ] {
        run(&server, sql).await;
    }
    let (reader, connection) = server
        .connect_as("walker", PASSWORD)
        .await
        .expect("connect as walker");
    let sql = walk("parent = 'root'");
    let mut seen: Vec<String> = reader
        .simple_query(&sql)
        .await
        .expect("walk as walker")
        .iter()
        .filter_map(|message| match message {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0).map(str::to_owned),
            _ => None,
        })
        .collect();
    seen.sort();
    assert_eq!(seen, ["a", "b"], "{engine}");
    assert_eq!(
        ids(&server, &sql).await,
        ["a", "b", "c", "d"],
        "{engine}: the superuser reads every row"
    );
    drop(reader);
    connection.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_policy_filters_a_strict_walk() {
    check_policy("document_strict").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_policy_filters_a_columnar_walk() {
    check_policy("columnar").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_policy_filters_a_kv_walk() {
    check_policy("kv").await;
}
