// SPDX-License-Identifier: BUSL-1.1

//! ORDER BY, LIMIT, OFFSET and FETCH after a set operation.
//!
//! The clauses after the last branch bound the combined rows of `UNION`,
//! `INTERSECT` and `EXCEPT`, on every engine. ORDER BY names output columns or
//! positions. A key the result cannot resolve is refused.

use tokio_postgres::types::Type;

use crate::harness::TestServer;

/// The rows of the left side.
const LEFT: [i64; 3] = [4, 2, 5];
/// The rows of the right side. `5` is on both sides.
const RIGHT: [i64; 3] = [3, 5, 1];

/// Each set operation, its trailing clauses, and the `v` column it answers.
const SHAPES: [(&str, &str, &[&str]); 8] = [
    ("UNION", "ORDER BY v", &["1", "2", "3", "4", "5"]),
    ("UNION", "ORDER BY v DESC LIMIT 2", &["5", "4"]),
    ("UNION", "ORDER BY v LIMIT 2 OFFSET 1", &["2", "3"]),
    ("UNION ALL", "ORDER BY v DESC LIMIT 3", &["5", "5", "4"]),
    ("INTERSECT", "ORDER BY v LIMIT 0", &[]),
    ("EXCEPT", "ORDER BY v DESC LIMIT 1", &["4"]),
    ("UNION", "ORDER BY 1 DESC LIMIT 1", &["5"]),
    ("UNION", "ORDER BY v * -1 LIMIT 2", &["5", "4"]),
];

/// The first column of each row `sql` answers.
async fn column(server: &TestServer, sql: &str) -> Vec<String> {
    server
        .query_text(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

async fn run(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// The `CREATE` statement of relation `name` on `engine`.
fn create_statement(engine: &str, name: &str) -> String {
    let columns = "(id TEXT PRIMARY KEY, v INT)";
    match engine {
        "strict" => {
            format!("CREATE COLLECTION {name} {columns} WITH (engine='document_strict')")
        }
        "schemaless" | "graph" => format!("CREATE COLLECTION {name}"),
        "columnar" => format!("CREATE COLLECTION {name} {columns} WITH (engine='columnar')"),
        "kv" => {
            format!("CREATE COLLECTION {name} (key TEXT PRIMARY KEY, v INT) WITH (engine='kv')")
        }
        "timeseries" => format!(
            "CREATE COLLECTION {name} (id TEXT, ts BIGINT TIME_KEY, v INT) \
             WITH (engine='timeseries')"
        ),
        "spatial" => format!(
            "CREATE COLLECTION {name} (id TEXT PRIMARY KEY, geom GEOMETRY SPATIAL_INDEX, v INT) \
             WITH (engine='spatial')"
        ),
        "vector" => format!(
            "CREATE COLLECTION {name} (id TEXT PRIMARY KEY, vec VECTOR(3), v INT) \
             WITH (engine='vector', primary='vector', vector_field='vec', dim=3)"
        ),
        "array" => {
            format!("CREATE ARRAY {name} DIMS (k INT64 [0..9]) ATTRS (v INT64) TILE_EXTENTS (10)")
        }
        other => panic!("unknown engine {other}"),
    }
}

/// The `INSERT` of the row `v` at position `i`.
fn insert_statement(engine: &str, name: &str, i: usize, v: i64) -> String {
    match engine {
        "array" => format!("INSERT INTO ARRAY {name} COORDS ({i}) VALUES ({v})"),
        "kv" => format!("INSERT INTO {name} (key, v) VALUES ('{v}', {v})"),
        "timeseries" => format!(
            "INSERT INTO {name} (id, ts, v) VALUES ('{v}', {}, {v})",
            1000 + i
        ),
        "spatial" => {
            format!("INSERT INTO {name} (id, geom, v) VALUES ('{v}', ST_Point(1,1), {v})")
        }
        "vector" => {
            format!("INSERT INTO {name} (id, vec, v) VALUES ('{v}', ARRAY[1.0,0.0,0.0], {v})")
        }
        _ => format!("INSERT INTO {name} (id, v) VALUES ('{v}', {v})"),
    }
}

/// Create and fill `{engine}_l` and `{engine}_r`.
async fn seed(server: &TestServer, engine: &str) {
    for (side, values) in [("l", LEFT), ("r", RIGHT)] {
        let name = format!("{engine}_{side}");
        run(server, &create_statement(engine, &name)).await;
        for (i, v) in values.into_iter().enumerate() {
            run(server, &insert_statement(engine, &name, i, v)).await;
        }
        if engine == "graph" {
            run(
                server,
                &format!(
                    "GRAPH INSERT EDGE IN '{name}' FROM '{}' TO '{}' TYPE 'k'",
                    values[0], values[1]
                ),
            )
            .await;
        }
    }
}

/// The FROM item that reads one side.
fn source(engine: &str, side: &str) -> String {
    match engine {
        "array" => format!("ARRAY_SLICE('{engine}_{side}', '{{k: [0, 9]}}')"),
        _ => format!("{engine}_{side}"),
    }
}

async fn check_engine(engine: &str) {
    let server = TestServer::start().await;
    seed(&server, engine).await;
    let left = format!("SELECT v FROM {}", source(engine, "l"));
    let right = format!("SELECT v FROM {}", source(engine, "r"));

    for (op, tail, want) in SHAPES {
        let sql = format!("{left} {op} {right} {tail}");
        assert_eq!(column(&server, &sql).await, want, "{sql}");
    }
    for (tail, want) in [
        ("UNION ALL {} LIMIT 1", 1),
        ("UNION {} FETCH FIRST 2 ROWS ONLY", 2),
        ("UNION ALL {} OFFSET 4", 2),
    ] {
        let sql = format!("{left} {}", tail.replace("{}", &right));
        assert_eq!(column(&server, &sql).await.len(), want, "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn document_strict_set_operation_takes_the_tail() {
    check_engine("strict").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schemaless_set_operation_takes_the_tail() {
    check_engine("schemaless").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_set_operation_takes_the_tail() {
    check_engine("columnar").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_set_operation_takes_the_tail() {
    check_engine("kv").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timeseries_set_operation_takes_the_tail() {
    check_engine("timeseries").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spatial_set_operation_takes_the_tail() {
    check_engine("spatial").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vector_set_operation_takes_the_tail() {
    check_engine("vector").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graph_set_operation_takes_the_tail() {
    check_engine("graph").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn array_set_operation_takes_the_tail() {
    check_engine("array").await;
}

/// A CTE body, a derived table and a chain of set operations keep the tail.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_nested_set_operation_keeps_its_tail() {
    let server = TestServer::start().await;
    seed(&server, "strict").await;
    let union = "SELECT v FROM strict_l UNION SELECT v FROM strict_r";

    let cases: [(String, &[&str]); 4] = [
        (
            format!("WITH c AS ({union} ORDER BY v DESC LIMIT 2) SELECT v FROM c ORDER BY v"),
            &["4", "5"],
        ),
        (
            format!("SELECT v FROM ({union} ORDER BY v LIMIT 2) AS d ORDER BY v"),
            &["1", "2"],
        ),
        (
            format!("SELECT count(*) FROM ({union} LIMIT 2) AS d"),
            &["2"],
        ),
        (
            format!("{union} UNION ALL SELECT v FROM strict_l ORDER BY v DESC LIMIT 3"),
            &["5", "5", "4"],
        ),
    ];
    for (sql, want) in cases {
        assert_eq!(column(&server, &sql).await, want, "{sql}");
    }
}

/// A key names an output column: by alias, by position among several, by the
/// text of an unaliased expression, or by a stored field under a schemaless
/// `*`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sort_key_names_an_output_column() {
    let server = TestServer::start().await;
    for engine in ["kv", "columnar", "strict", "schemaless"] {
        seed(&server, engine).await;
    }

    for engine in ["kv", "columnar"] {
        let sql = format!(
            "SELECT v AS x FROM {engine}_l UNION SELECT v FROM {engine}_r \
             ORDER BY x DESC LIMIT 2"
        );
        assert_eq!(column(&server, &sql).await, ["5", "4"], "{sql}");
    }

    let sql = "SELECT id, v FROM strict_l UNION SELECT id, v FROM strict_r \
               ORDER BY 2 DESC, id LIMIT 3";
    assert_eq!(column(&server, sql).await, ["5", "4", "3"], "{sql}");

    let sql = "SELECT v FROM strict_l UNION SELECT v FROM strict_r \
               ORDER BY abs(v - 3), v";
    assert_eq!(
        column(&server, sql).await,
        ["3", "2", "4", "1", "5"],
        "{sql}"
    );

    let sql = "SELECT count(*) FROM strict_l UNION ALL SELECT max(v) FROM strict_r \
               ORDER BY count(*) DESC";
    assert_eq!(column(&server, sql).await, ["5", "3"], "{sql}");

    let sql = "SELECT * FROM schemaless_l UNION SELECT * FROM schemaless_r \
               ORDER BY v DESC LIMIT 2";
    let rows = server
        .query_named_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let values: Vec<&str> = rows.iter().map(|row| row["v"].as_str()).collect();
    assert_eq!(values, ["5", "4"], "{sql}");
}

/// A tail under `IN` and `ALL` bounds the rows the predicate compares with.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tail_bounds_the_set_of_a_predicate_subquery() {
    let server = TestServer::start().await;
    seed(&server, "strict").await;

    let sql = "SELECT v FROM strict_l WHERE v IN \
               (SELECT v + 0 FROM strict_l UNION SELECT v + 0 FROM strict_r \
                ORDER BY 1 DESC LIMIT 2) \
               ORDER BY v";
    assert_eq!(column(&server, sql).await, ["4", "5"], "{sql}");

    let sql = "SELECT v FROM strict_l WHERE v > ALL \
               (SELECT v + 0 FROM strict_r UNION SELECT v + 0 FROM strict_r \
                ORDER BY 1 LIMIT 2) \
               ORDER BY v";
    assert_eq!(column(&server, sql).await, ["4", "5"], "{sql}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clause_the_result_cannot_take_is_refused() {
    let server = TestServer::start().await;
    seed(&server, "strict").await;
    let union = "SELECT v FROM strict_l UNION SELECT v FROM strict_r";

    for (tail, sqlstate) in [
        ("ORDER BY nope", "42703"),
        ("ORDER BY id", "42703"),
        ("ORDER BY 2", "42P10"),
        ("ORDER BY strict_l.v", "42P10"),
        ("ORDER BY max(v)", "0A000"),
        ("LIMIT -1", "2201W"),
        ("FOR UPDATE", "0A000"),
    ] {
        server
            .expect_error(&format!("{union} {tail}"), &format!("SQLSTATE {sqlstate}"))
            .await;
    }
    server
        .expect_error(
            "SELECT v, id AS v FROM strict_l UNION SELECT v, id FROM strict_r ORDER BY v",
            "SQLSTATE 42702",
        )
        .await;
}

/// A `WITH RECURSIVE` definition takes no trailing clause. Its reader does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recursive_definition_with_a_tail_is_refused() {
    let server = TestServer::start().await;
    let body = "SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 5";

    for tail in ["LIMIT 3", "ORDER BY n", "OFFSET 1"] {
        server
            .expect_error(
                &format!("WITH RECURSIVE c(n) AS ({body} {tail}) SELECT n FROM c"),
                "SQLSTATE 0A000",
            )
            .await;
    }
    let sql = format!("WITH RECURSIVE c(n) AS ({body}) SELECT n FROM c ORDER BY n LIMIT 3");
    assert_eq!(column(&server, &sql).await, ["1", "2", "3"], "{sql}");
}

/// A bound `LIMIT` cuts the combined rows on the extended protocol.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_extended_query_binds_the_limit_of_a_set_operation() {
    let server = TestServer::start().await;
    seed(&server, "strict").await;

    let sql = "SELECT id, v FROM strict_l UNION SELECT id, v FROM strict_r \
               ORDER BY v DESC LIMIT $1";
    let statement = server
        .client
        .prepare_typed(sql, &[Type::INT8])
        .await
        .unwrap_or_else(|e| panic!("prepare {sql}: {e}"));
    let rows = server
        .client
        .query(&statement, &[&2i64])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let ids: Vec<&str> = rows.iter().map(|row| row.get(0)).collect();
    assert_eq!(ids, ["5", "4"], "{sql}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_http_route_applies_the_tail() {
    let server = TestServer::start().await;
    seed(&server, "strict").await;

    let sql = "SELECT id FROM strict_l UNION SELECT id FROM strict_r ORDER BY id DESC LIMIT 2";
    let (status, body) = server.http_query(sql).await;
    assert_eq!(status, 200, "{body}");
    let answer: serde_json::Value = serde_json::from_str(&body).expect("a JSON answer");
    let ids: Vec<Option<&str>> = answer["rows"]
        .as_array()
        .unwrap_or_else(|| panic!("rows in {body}"))
        .iter()
        .map(|row| row["id"].as_str())
        .collect();
    assert_eq!(ids, [Some("5"), Some("4")], "{body}");
}
