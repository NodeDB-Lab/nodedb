// SPDX-License-Identifier: BUSL-1.1

//! A subquery over a join reads the column of the relation the query names.
//!
//! `{e}_a` holds ids 1, 2, 3. `{e}_b` joins them as (a, b) = (1,2), (2,3),
//! (3,1). `{e}_u` holds id 1 only, so a predicate on `b.id` keeps (3,1). A
//! probe that reads `a.id` keeps (1,2).

use tokio_postgres::types::Type;

use crate::harness::TestServer;

async fn run(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn rows(server: &TestServer, sql: &str) -> Vec<Vec<String>> {
    let mut rows = server
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    rows.sort();
    rows
}

fn create_statement(engine: &str, name: &str) -> String {
    let columns = "(id INT PRIMARY KEY, aid INT, k INT)";
    match engine {
        "strict" => format!("CREATE COLLECTION {name} {columns} WITH (engine='document_strict')"),
        "schemaless" | "graph" => {
            format!("CREATE COLLECTION {name} {columns} WITH (engine='document_schemaless')")
        }
        "columnar" => format!("CREATE COLLECTION {name} {columns} WITH (engine='columnar')"),
        "kv" => format!("CREATE COLLECTION {name} {columns} WITH (engine='kv')"),
        "timeseries" => format!(
            "CREATE COLLECTION {name} (ts BIGINT TIME_KEY, id INT, aid INT, k INT) \
             WITH (engine='timeseries')"
        ),
        "spatial" => format!(
            "CREATE COLLECTION {name} \
             (id INT PRIMARY KEY, geom GEOMETRY SPATIAL_INDEX, aid INT, k INT) \
             WITH (engine='spatial')"
        ),
        "vector" => format!(
            "CREATE COLLECTION {name} (id INT PRIMARY KEY, vec VECTOR(3), aid INT, k INT) \
             WITH (engine='vector', primary='vector', vector_field='vec', dim=3)"
        ),
        other => panic!("unknown engine {other}"),
    }
}

fn insert_statement(engine: &str, name: &str, i: usize, row: (i64, i64, i64)) -> String {
    let (id, aid, k) = row;
    match engine {
        "timeseries" => format!(
            "INSERT INTO {name} (ts, id, aid, k) VALUES ({}, {id}, {aid}, {k})",
            1000 + i
        ),
        "spatial" => format!(
            "INSERT INTO {name} (id, geom, aid, k) VALUES ({id}, ST_Point(1,1), {aid}, {k})"
        ),
        "vector" => format!(
            "INSERT INTO {name} (id, vec, aid, k) VALUES ({id}, ARRAY[1.0,0.0,0.0], {aid}, {k})"
        ),
        _ => format!("INSERT INTO {name} (id, aid, k) VALUES ({id}, {aid}, {k})"),
    }
}

async fn seed(server: &TestServer, engine: &str) {
    let a: &[(i64, i64, i64)] = &[(1, 0, 100), (2, 0, 200), (3, 0, 300)];
    let b: &[(i64, i64, i64)] = &[(2, 1, 200), (3, 2, 300), (1, 3, 100)];
    let u: &[(i64, i64, i64)] = &[(1, 0, 0)];
    for (side, stored) in [("a", a), ("b", b), ("u", u)] {
        let name = format!("{engine}_{side}");
        run(server, &create_statement(engine, &name)).await;
        for (i, row) in stored.iter().enumerate() {
            run(server, &insert_statement(engine, &name, i, *row)).await;
        }
        if engine == "graph" {
            run(
                server,
                &format!("GRAPH INSERT EDGE IN '{name}' FROM '1' TO '2' TYPE 'k'"),
            )
            .await;
        }
    }
}

/// The join of `{engine}_a` and `{engine}_b` whose rows `predicate` keeps.
fn joined(engine: &str, predicate: &str) -> String {
    format!(
        "SELECT a.id, b.id FROM {engine}_a a JOIN {engine}_b b ON a.id = b.aid WHERE {predicate}"
    )
}

async fn check_engine(engine: &str) {
    let server = TestServer::start().await;
    seed(&server, engine).await;
    let u = format!("{engine}_u");
    for predicate in [
        format!("b.id IN (SELECT id FROM {u})"),
        format!("EXISTS (SELECT 1 FROM {u} u WHERE u.id = b.id)"),
    ] {
        let sql = joined(engine, &predicate);
        assert_eq!(rows(&server, &sql).await, [["3", "1"]], "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_strict_join_subquery_reads_the_named_relation() {
    check_engine("strict").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_schemaless_join_subquery_reads_the_named_relation() {
    check_engine("schemaless").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_columnar_join_subquery_reads_the_named_relation() {
    check_engine("columnar").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kv_join_subquery_reads_the_named_relation() {
    check_engine("kv").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_timeseries_join_subquery_reads_the_named_relation() {
    check_engine("timeseries").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_spatial_join_subquery_reads_the_named_relation() {
    check_engine("spatial").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vector_join_subquery_reads_the_named_relation() {
    check_engine("vector").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_graph_join_subquery_reads_the_named_relation() {
    check_engine("graph").await;
}

/// Every subquery form, LEFT JOIN and a self join key on the named relation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_subquery_form_over_a_join_reads_the_named_relation() {
    let server = TestServer::start().await;
    seed(&server, "strict").await;

    let kept: &[&[&str]] = &[&["3", "1"]];
    let dropped: &[&[&str]] = &[&["1", "2"], &["2", "3"]];
    for (predicate, want) in [
        ("b.id = ANY (SELECT id FROM strict_u)", kept),
        ("b.id NOT IN (SELECT id FROM strict_u)", dropped),
        ("b.id <> ALL (SELECT id FROM strict_u)", dropped),
        (
            "NOT EXISTS (SELECT 1 FROM strict_u u WHERE u.id = b.id)",
            dropped,
        ),
        (
            "b.id IN (SELECT u.id FROM strict_u u WHERE u.id = b.id)",
            kept,
        ),
        (
            "b.id = (SELECT max(u.id) FROM strict_u u WHERE u.id = b.id)",
            kept,
        ),
        (
            "b.id IN (SELECT id FROM strict_u) AND a.id IN (SELECT id FROM strict_a)",
            kept,
        ),
    ] {
        let sql = joined("strict", predicate);
        assert_eq!(rows(&server, &sql).await, want, "{sql}");
    }

    for sql in [
        "SELECT a.id, b.id FROM strict_a a LEFT JOIN strict_b b ON a.id = b.aid \
         WHERE b.id IN (SELECT id FROM strict_u)",
        "SELECT x.id, y.id FROM strict_b x JOIN strict_b y ON x.id = y.aid \
         WHERE y.id IN (SELECT id FROM strict_u)",
    ] {
        assert_eq!(rows(&server, sql).await, [["3", "1"]], "{sql}");
    }

    let sql = "SELECT a.id, b.id, (SELECT max(u.id) FROM strict_u u WHERE u.id = b.id) \
               FROM strict_a a JOIN strict_b b ON a.id = b.aid \
               WHERE EXISTS (SELECT 1 FROM strict_u u WHERE u.id = b.id)";
    assert_eq!(rows(&server, sql).await, [["3", "1", "1"]], "{sql}");
}

/// `INSERT ... SELECT` stores the row the predicate keeps.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_insert_select_over_a_join_subquery_stores_the_kept_row() {
    let server = TestServer::start().await;
    seed(&server, "strict").await;
    run(
        &server,
        "CREATE COLLECTION kept (id INT PRIMARY KEY, aid INT) WITH (engine='document_strict')",
    )
    .await;
    run(
        &server,
        "INSERT INTO kept (id, aid) SELECT b.id, a.id FROM strict_a a \
         JOIN strict_b b ON a.id = b.aid WHERE b.id IN (SELECT id FROM strict_u)",
    )
    .await;
    assert_eq!(
        rows(&server, "SELECT id, aid FROM kept").await,
        [["1", "3"]]
    );
}

/// The integer at column `i`, under either width the server reports.
fn int_at(row: &tokio_postgres::Row, i: usize) -> i64 {
    row.try_get::<_, i32>(i)
        .map(i64::from)
        .unwrap_or_else(|_| row.get(i))
}

/// The extended protocol keys on the named relation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_extended_join_subquery_reads_the_named_relation() {
    let server = TestServer::start().await;
    seed(&server, "strict").await;
    let sql = joined("strict", "b.id IN (SELECT id FROM strict_u WHERE id < $1)");
    let statement = server
        .client
        .prepare_typed(&sql, &[Type::INT8])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let found = server
        .client
        .query(&statement, &[&10i64])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let ids: Vec<(i64, i64)> = found
        .iter()
        .map(|row| (int_at(row, 0), int_at(row, 1)))
        .collect();
    assert_eq!(ids, [(3, 1)], "{sql}");
}
