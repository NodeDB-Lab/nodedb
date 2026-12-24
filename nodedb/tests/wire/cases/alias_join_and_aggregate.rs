// SPDX-License-Identifier: BUSL-1.1

//! An alias names the value of its own SELECT entry over a join, and over a
//! grouped read whose aggregate takes a GROUP BY key's name.

use crate::harness::TestServer;

/// Each row's cells, with a numeric cell in one spelling.
async fn rows(srv: &TestServer, sql: &str) -> Vec<Vec<String>> {
    srv.query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(|cell| cell.parse::<f64>().map_or(cell, |n| n.to_string()))
                .collect()
        })
        .collect()
}

fn want(rows: &[&[&str]]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|row| row.iter().map(|cell| (*cell).to_string()).collect())
        .collect()
}

async fn exec(srv: &TestServer, sql: &str) {
    srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn assert_join_aliases(engine: &str, key: &str) {
    let srv = TestServer::start().await;
    let (p, q) = (format!("ja_{engine}_p"), format!("ja_{engine}_q"));
    for sql in [
        format!(
            "CREATE COLLECTION {p} ({key} TEXT PRIMARY KEY, a INT, b INT) \
             WITH (engine='{engine}')"
        ),
        format!("CREATE COLLECTION {q} ({key} TEXT PRIMARY KEY, s INT) WITH (engine='{engine}')"),
        format!("INSERT INTO {p} ({key}, a, b) VALUES ('1', 1, 2)"),
        format!("INSERT INTO {q} ({key}, s) VALUES ('1', 30)"),
    ] {
        exec(&srv, &sql).await;
    }

    let join = format!("FROM {p} p JOIN {q} q ON p.{key} = q.{key}");
    let other = "SELECT p.a AS s, q.s AS t";
    let swap = "SELECT p.a AS b, p.b AS a";
    let lateral = format!(
        "FROM {p} p, LATERAL (SELECT s FROM {q} q WHERE q.{key} = p.{key} ORDER BY s LIMIT 1) x"
    );
    for (sql, expected) in [
        (format!("{other} {join}"), ["1", "30"]),
        (format!("{swap} {join}"), ["1", "2"]),
        (format!("SELECT p.a AS s, p.a AS t {join}"), ["1", "1"]),
        (
            format!("{other} FROM {p} p LEFT JOIN {q} q ON p.{key} = q.{key}"),
            ["1", "30"],
        ),
        (
            format!("{other} FROM {p} p JOIN {q} q USING ({key})"),
            ["1", "30"],
        ),
        (
            format!("SELECT u.s, u.t FROM ({other} {join}) u"),
            ["1", "30"],
        ),
        (format!("SELECT * FROM ({swap} {join}) u"), ["1", "2"]),
        (
            format!("WITH w AS ({swap} {join}) SELECT b, a FROM w"),
            ["1", "2"],
        ),
    ] {
        assert_eq!(rows(&srv, &sql).await, want(&[&expected]), "{sql}");
    }

    // A LATERAL with LIMIT scans its inner relation as documents.
    let laterals = [
        (format!("SELECT p.a AS s, x.s AS t {lateral}"), ["1", "30"]),
        (format!("{swap} {lateral}"), ["1", "2"]),
    ];
    for (sql, expected) in laterals {
        if engine.starts_with("document") {
            assert_eq!(rows(&srv, &sql).await, want(&[&expected]), "{sql}");
        } else {
            srv.expect_error(&sql, "SQLSTATE 42601").await;
        }
    }
}

async fn assert_aggregate_aliases(engine: &str, key: &str) {
    let srv = TestServer::start().await;
    let c = format!("ga_{engine}");
    exec(
        &srv,
        &format!(
            "CREATE COLLECTION {c} ({key} TEXT PRIMARY KEY, a INT, b INT) \
             WITH (engine='{engine}')"
        ),
    )
    .await;
    for (id, a, b) in [("1", 7, 20), ("2", 7, 30), ("3", 9, 40)] {
        exec(
            &srv,
            &format!("INSERT INTO {c} ({key}, a, b) VALUES ('{id}', {a}, {b})"),
        )
        .await;
    }

    let counted = format!("SELECT a AS b, count(*) AS a FROM {c} GROUP BY a");
    for (sql, expected) in [
        (counted.clone(), want(&[&["7", "2"], &["9", "1"]])),
        (
            format!("SELECT a AS b, sum(b) AS a FROM {c} GROUP BY a"),
            want(&[&["7", "50"], &["9", "40"]]),
        ),
        (
            format!("SELECT a AS k, count(*) AS a FROM {c} GROUP BY k"),
            want(&[&["7", "2"], &["9", "1"]]),
        ),
        (
            format!("SELECT a, count(*) AS a FROM {c} GROUP BY a"),
            want(&[&["7", "2"], &["9", "1"]]),
        ),
        // HAVING reads the input column `a`, the key.
        (format!("{counted} HAVING a > 8"), want(&[&["9", "1"]])),
        (
            format!("{counted} HAVING count(*) > 1"),
            want(&[&["7", "2"]]),
        ),
        (
            format!("SELECT z.b, z.a FROM ({counted}) z"),
            want(&[&["7", "2"], &["9", "1"]]),
        ),
    ] {
        let mut got = rows(&srv, &sql).await;
        got.sort();
        assert_eq!(got, expected, "{sql}");
    }
    // ORDER BY reads the output column it names.
    for (order, expected) in [
        ("ORDER BY a", want(&[&["9", "1"], &["7", "2"]])),
        ("ORDER BY a DESC", want(&[&["7", "2"], &["9", "1"]])),
        ("ORDER BY b", want(&[&["7", "2"], &["9", "1"]])),
        ("ORDER BY b DESC LIMIT 1", want(&[&["9", "1"]])),
    ] {
        let sql = format!("{counted} {order}");
        assert_eq!(rows(&srv, &sql).await, expected, "{sql}");
    }
}

macro_rules! engine_tests {
    ($join:ident, $grouped:ident, $engine:literal, $key:literal) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $join() {
            assert_join_aliases($engine, $key).await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $grouped() {
            assert_aggregate_aliases($engine, $key).await;
        }
    };
}

engine_tests!(
    strict_join_alias_reads_its_entry,
    strict_aggregate_alias_reads_its_value,
    "document_strict",
    "id"
);
engine_tests!(
    schemaless_join_alias_reads_its_entry,
    schemaless_aggregate_alias_reads_its_value,
    "document_schemaless",
    "id"
);
engine_tests!(
    columnar_join_alias_reads_its_entry,
    columnar_aggregate_alias_reads_its_value,
    "columnar",
    "id"
);
engine_tests!(
    kv_join_alias_reads_its_entry,
    kv_aggregate_alias_reads_its_value,
    "kv",
    "key"
);
