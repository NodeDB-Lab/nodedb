// SPDX-License-Identifier: BUSL-1.1

//! A window call inside a SELECT-list expression.
//!
//! The window runs over the rows WHERE keeps and the expression reads its
//! value per row. Each engine that scans rows answers the same values. No
//! result shows the key that carries the value. A window call in a clause
//! that holds none is refused with the form that works.
//!
//! The mutation that turns the value tests red: take a window spec only from
//! an item that is itself a window call. Each query then answers 42883.

use crate::harness::TestServer;

/// `(id, a, g)` rows: a tie on `g` and one NULL `a`.
const ROWS: [(i64, &str, &str); 3] = [(1, "10", "x"), (2, "20", "x"), (3, "NULL", "y")];

async fn seeded() -> TestServer {
    let srv = TestServer::start().await;
    for (name, options) in [
        (
            "w_strict",
            "(id BIGINT PRIMARY KEY, a BIGINT, g TEXT) WITH (engine='document_strict')",
        ),
        (
            "w_columnar",
            "(id BIGINT PRIMARY KEY, a BIGINT, g TEXT) WITH (engine='columnar')",
        ),
        (
            "w_kv",
            "(id BIGINT PRIMARY KEY, a BIGINT, g TEXT) WITH (engine='kv')",
        ),
        ("w_schemaless", "WITH (engine='document_schemaless')"),
    ] {
        exec(&srv, &format!("CREATE COLLECTION {name} {options}")).await;
        for (id, a, g) in ROWS {
            exec(
                &srv,
                &format!("INSERT INTO {name} (id, a, g) VALUES ({id}, {a}, '{g}')"),
            )
            .await;
        }
    }
    srv
}

const RELATIONS: [&str; 4] = ["w_strict", "w_columnar", "w_kv", "w_schemaless"];

async fn exec(srv: &TestServer, sql: &str) {
    srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// The rows of `sql` as `a|b;c|d`. NULL reads as an empty cell.
async fn read(srv: &TestServer, sql: &str) -> String {
    srv.query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .map(|row| row.join("|"))
        .collect::<Vec<_>>()
        .join(";")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_engine_reads_a_nested_window_value() {
    let srv = seeded().await;
    for t in RELATIONS {
        for (item, want) in [
            ("ROW_NUMBER() OVER (ORDER BY id DESC) + 1", "1|4;2|3;3|2"),
            ("(ROW_NUMBER() OVER (ORDER BY id DESC))", "1|3;2|2;3|1"),
            (
                "CAST(COUNT(*) OVER (PARTITION BY g) AS TEXT)",
                "1|2;2|2;3|1",
            ),
            (
                "CASE WHEN ROW_NUMBER() OVER (ORDER BY id) = 1 THEN 'first' ELSE g END",
                "1|first;2|x;3|y",
            ),
            ("COALESCE(LAG(a) OVER (ORDER BY id), -1)", "1|-1;2|10;3|20"),
            // A NULL operand gives NULL, and the sum skips it.
            ("SUM(a) OVER () - a", "1|20;2|10;3|"),
            ("MAX(a) OVER () - MIN(a) OVER ()", "1|10;2|10;3|10"),
        ] {
            let sql = format!("SELECT id, {item} AS n FROM {t} ORDER BY id");
            assert_eq!(read(&srv, &sql).await, want, "{sql}");
        }
        let sql = format!("SELECT id, ROUND(AVG(a) OVER (), 2) AS n FROM {t} WHERE id = 1");
        let got = read(&srv, &sql).await;
        let value: f64 = got
            .strip_prefix("1|")
            .and_then(|v| v.parse().ok())
            .unwrap_or_else(|| panic!("{sql}: {got}"));
        assert_eq!(value, 10.0, "{sql}: the window reads the rows WHERE keeps");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_clause_after_the_window_reads_the_expression() {
    let srv = seeded().await;
    for t in RELATIONS {
        for (sql, want) in [
            (
                format!("SELECT id, ROW_NUMBER() OVER (ORDER BY id) * -1 AS n FROM {t} ORDER BY n"),
                "3|-3;2|-2;1|-1",
            ),
            (
                format!(
                    "SELECT id, ROW_NUMBER() OVER (ORDER BY id) * -1 AS n FROM {t} \
                     ORDER BY n LIMIT 1 OFFSET 1"
                ),
                "2|-2",
            ),
            (
                format!(
                    "SELECT n FROM (SELECT id, ROW_NUMBER() OVER (ORDER BY id) + 10 AS n \
                     FROM {t}) q WHERE n > 11 ORDER BY n"
                ),
                "12;13",
            ),
            // Two rows of `g = 'x'` show one value, so DISTINCT keeps one.
            // Mutation: keep the window key in the DISTINCT row.
            (
                format!(
                    "SELECT DISTINCT g, ROW_NUMBER() OVER (ORDER BY id) * 0 AS z FROM {t} \
                     ORDER BY g"
                ),
                "x|0;y|0",
            ),
        ] {
            assert_eq!(read(&srv, &sql).await, want, "{sql}");
        }
    }
}

/// Mutation: name the window key without the working mark, and `*` shows it
/// as a fifth column.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_star_beside_the_expression_shows_no_window_key() {
    let srv = seeded().await;
    for t in RELATIONS {
        let sql = format!("SELECT *, ROW_NUMBER() OVER (ORDER BY id) + 1 AS n FROM {t}");
        let mut rows = srv
            .query_named_rows(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        rows.sort_by_key(|row| row["id"].clone());
        assert_eq!(rows.len(), 3, "{sql}");
        for (row, want) in rows.iter().zip(["2", "3", "4"]) {
            assert_eq!(row["n"], want, "{sql}");
            let mut names: Vec<&str> = row.keys().map(String::as_str).collect();
            names.sort_unstable();
            assert_eq!(names, ["a", "g", "id", "n"], "{sql}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_reads_a_nested_window_value() {
    let srv = seeded().await;
    let sql = "SELECT s.id, ROW_NUMBER() OVER (ORDER BY s.id DESC) + 1 AS n \
               FROM w_strict s JOIN w_columnar k ON k.id = s.id ORDER BY s.id";
    assert_eq!(read(&srv, sql).await, "1|4;2|3;3|2", "{sql}");
}

/// Mutation: pass a whole source row through, and the target stores the
/// window key beside `n`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn insert_select_stores_no_window_key() {
    let srv = seeded().await;
    exec(
        &srv,
        "CREATE COLLECTION w_copy WITH (engine='document_schemaless')",
    )
    .await;
    exec(
        &srv,
        "INSERT INTO w_copy SELECT * FROM \
         (SELECT *, ROW_NUMBER() OVER (ORDER BY id) + 1 AS n FROM w_columnar) q",
    )
    .await;
    let rows = srv
        .query_named_rows("SELECT * FROM w_copy")
        .await
        .expect("read the copy");
    assert_eq!(rows.len(), 3);
    for row in rows {
        assert!(
            row.keys()
                .all(|key| ["id", "a", "g", "n"].contains(&key.as_str())),
            "{row:?}"
        );
    }
}

/// Mutation: drop the placement check. `SUM(a) OVER () = 30` in WHERE then
/// answers no rows, QUALIFY is read as absent, and a FROM-less window answers
/// NULL.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_window_with_no_value_to_read_is_refused() {
    let srv = seeded().await;
    for (sql, state) in [
        (
            "SELECT id FROM w_strict WHERE ROW_NUMBER() OVER () = 1",
            "42P20",
        ),
        ("SELECT id FROM w_strict WHERE SUM(a) OVER () = 30", "42P20"),
        (
            "SELECT SUM(ROW_NUMBER() OVER ()) OVER () FROM w_strict",
            "42P20",
        ),
        (
            "SELECT id FROM w_strict QUALIFY ROW_NUMBER() OVER () = 1",
            "0A000",
        ),
        (
            "SELECT id FROM w_strict ORDER BY ROW_NUMBER() OVER (ORDER BY a)",
            "0A000",
        ),
        ("SELECT ROW_NUMBER() OVER ()", "0A000"),
    ] {
        srv.expect_error(sql, state).await;
    }
}
