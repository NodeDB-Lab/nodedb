// SPDX-License-Identifier: BUSL-1.1

//! Each step of `WITH RECURSIVE` evaluates the recursive arm's SELECT list.
//!
//! `t` holds the chain a, b, c with v = 10, 20, 30, and c's `w` is NULL. A
//! recursion that returns stored rows answers NULL for a computed column and
//! the anchor's names for the arm's values. Mutation: skip `step_columns` in
//! the step of `recursive_iterate`.

use tokio_postgres::types::Type;

use crate::harness::TestServer;

const PASSWORD: &str = "select-list-secret-42";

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

async fn seeded(engine: &str) -> TestServer {
    let server = TestServer::start().await;
    for sql in [
        &format!(
            "CREATE COLLECTION t (id TEXT PRIMARY KEY, parent TEXT, v INT, w INT) \
             WITH (engine='{engine}')"
        ),
        "INSERT INTO t (id, parent, v, w) VALUES ('a', 'root', 10, 1)",
        "INSERT INTO t (id, parent, v, w) VALUES ('b', 'a', 20, 2)",
        "INSERT INTO t (id, parent, v, w) VALUES ('c', 'b', 30, NULL)",
    ] {
        run(&server, sql).await;
    }
    server
}

/// `outer` over the walk from the row under 'root'.
fn walk(columns: &str, anchor: &str, step: &str, tail: &str, outer: &str) -> String {
    format!(
        "WITH RECURSIVE r{columns} AS (SELECT {anchor} FROM t WHERE parent = 'root' \
         UNION ALL SELECT {step} FROM t c JOIN r ON c.parent = r.id{tail}) SELECT {outer} FROM r"
    )
}

async fn check_engine(engine: &str) {
    let server = seeded(engine).await;
    let depth = ("id, 0 AS depth", "c.id, r.depth + 1");
    for (sql, want) in [
        (
            walk("", depth.0, depth.1, "", "id, depth"),
            &[["a", "0"], ["b", "1"], ["c", "2"]][..],
        ),
        (
            walk("", depth.0, depth.1, "", "*"),
            &[["a", "0"], ["b", "1"], ["c", "2"]],
        ),
        (
            walk("(id, n)", "id, 0", "c.id, r.n + 1", "", "id, n"),
            &[["a", "0"], ["b", "1"], ["c", "2"]],
        ),
        // The predicate reads the CTE's computed column and stops the walk.
        (
            walk("", depth.0, depth.1, " WHERE r.depth < 1", "id, depth"),
            &[["a", "0"], ["b", "1"]],
        ),
        (
            walk("", "id, v", "c.id, c.v + r.v", "", "id, v"),
            &[["a", "10"], ["b", "30"], ["c", "60"]],
        ),
        (
            walk("", "id, v", "c.id, r.v", "", "id, v"),
            &[["a", "10"], ["b", "10"], ["c", "10"]],
        ),
        (
            walk("", "id, 'x' AS tag", "c.id, 'y'", "", "id, tag"),
            &[["a", "x"], ["b", "y"], ["c", "y"]],
        ),
        (
            walk(
                "",
                "id, id AS path",
                "c.id, r.path || '/' || c.id",
                "",
                "id, path",
            ),
            &[["a", "a"], ["b", "a/b"], ["c", "a/b/c"]],
        ),
        // The query over the CTE filters on the computed column.
        (
            walk("", depth.0, depth.1, "", "id, depth") + " WHERE depth >= 1",
            &[["b", "1"], ["c", "2"]],
        ),
    ] {
        assert_eq!(rows(&server, &sql).await, want, "{engine}: {sql}");
    }

    // A NULL operand makes the computed value NULL.
    let sql = walk("", "id, w AS total", "c.id, c.w + r.total", "", "id") + " WHERE total IS NULL";
    assert_eq!(rows(&server, &sql).await, [["c"]], "{engine}: {sql}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_strict_step_evaluates_its_select_list() {
    check_engine("document_strict").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_schemaless_step_evaluates_its_select_list() {
    check_engine("document_schemaless").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_columnar_step_evaluates_its_select_list() {
    check_engine("columnar").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kv_step_evaluates_its_select_list() {
    check_engine("kv").await;
}

/// UNION compares the values each step returns. Every row answers 1, so one
/// row stays. Wrong value: three rows, one per stored document.
/// Mutation: key the distinct set on the stored row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn union_removes_duplicates_of_the_computed_row() {
    let server = seeded("document_strict").await;
    let sql = "WITH RECURSIVE r(id, k) AS (SELECT 'a', 1 FROM t WHERE parent = 'root' \
               UNION SELECT 'a', 1 FROM t c JOIN r ON c.parent = r.id) SELECT k FROM r";
    assert_eq!(rows(&server, sql).await, [["1"]], "{sql}");
}

/// A clause or a column the step cannot evaluate is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_arm_the_step_cannot_evaluate_is_refused() {
    let server = seeded("document_strict").await;
    for (sql, state) in [
        (walk("", "id, v", "c.id", "", "id"), "SQLSTATE 42601"),
        (walk("", "id", "c.id, c.v", "", "id"), "SQLSTATE 42601"),
        (walk("", "id", "c.nope", "", "id"), "SQLSTATE 42703"),
        (
            walk("", "id, v", "c.id, count(*)", "", "id"),
            "SQLSTATE 0A000",
        ),
        (
            walk("", "id, v", "c.id, c.v", " GROUP BY c.id, c.v", "id"),
            "SQLSTATE 0A000",
        ),
        (
            walk("", "id, v", "c.id, c.v", " LIMIT 1", "id"),
            "SQLSTATE 0A000",
        ),
        (
            walk("", "DISTINCT id, v", "c.id, c.v", "", "id"),
            "SQLSTATE 0A000",
        ),
    ] {
        server.expect_error(&sql, state).await;
    }
}

/// The extended protocol announces and returns the computed column.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_extended_protocol_returns_the_computed_column() {
    let server = seeded("document_strict").await;
    let sql =
        walk("", "id, 0 AS depth", "c.id, r.depth + 1", "", "id, depth").replace("'root'", "$1");
    let statement = server
        .client
        .prepare_typed(&sql, &[Type::TEXT])
        .await
        .expect("prepare");
    let names: Vec<&str> = statement.columns().iter().map(|c| c.name()).collect();
    assert_eq!(names, ["id", "depth"]);
    let returned = server
        .client
        .query(&statement, &[&"root"])
        .await
        .expect("query");
    let mut ids: Vec<String> = returned.iter().map(|row| row.get(0)).collect();
    ids.sort();
    assert_eq!(ids, ["a", "b", "c"]);
}

/// A redaction rule on `v` follows the column through the CTE. The mask
/// shows, or the statement is refused. The stored value never shows.
/// Mutation: return no reads from `expr_reads::recursive::reads`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_redacted_column_never_shows_through_a_step() {
    let server = seeded("document_strict").await;
    for sql in [
        &format!("CREATE USER masked PASSWORD '{PASSWORD}'"),
        "GRANT ROLE readwrite TO masked",
        "CREATE REDACTION POLICY hide_v ON t FOR ROLE readwrite (v MASK '***')",
    ] {
        run(&server, sql).await;
    }
    let (reader, connection) = server
        .connect_as("masked", PASSWORD)
        .await
        .expect("connect as masked");
    for sql in [
        walk("", "id, v", "c.id, c.v", "", "id, v"),
        walk("", "id, v AS x", "c.id, c.v", "", "id, x"),
        walk("(id, x)", "id, v", "c.id, c.v", "", "id, x"),
        walk("", "id, 0 AS x", "c.id, c.v", "", "id, x"),
        walk("", "id, v AS x", "c.id, r.x + 1", "", "id, x"),
    ] {
        // A refusal shows no value.
        let Ok(messages) = reader.simple_query(&sql).await else {
            continue;
        };
        for message in &messages {
            if let tokio_postgres::SimpleQueryMessage::Row(row) = message {
                let shown = row.get(1).unwrap_or_default();
                assert!(shown == "***" || shown == "0", "{sql}: shows {shown}");
            }
        }
    }
    drop(reader);
    connection.abort();
}
