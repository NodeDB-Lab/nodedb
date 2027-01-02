// SPDX-License-Identifier: BUSL-1.1

//! A query around a named relation whose body is a star over a join of
//! relations with undeclared fields.
//!
//! The rows of the join key each field `side.column`, and the query reads
//! `column`. No catalog lists an undeclared field, so the rows take their bare
//! names when the query runs.

use tokio_postgres::SimpleQueryMessage;

use crate::harness::TestServer;

const JOINED: &str = "SELECT * FROM nj_t t JOIN nj_r r ON r.rg = t.g";

async fn start() -> TestServer {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION nj_t (id INT PRIMARY KEY, g TEXT, n INT)",
        "CREATE COLLECTION nj_r (rid INT PRIMARY KEY, rg TEXT, name TEXT)",
        "INSERT INTO nj_t (id, g, n, extra) VALUES (1, 'x', 3, 'more')",
        "INSERT INTO nj_t (id, g, n) VALUES (2, 'x', 5)",
        "INSERT INTO nj_r (rid, rg, name) VALUES (10, 'x', 'Ex')",
    ] {
        server.exec(sql).await.expect(sql);
    }
    server
}

/// Each row as its `(header, value)` cells in header order, rows sorted. The
/// fields of a row with undeclared fields have no order of their own.
async fn cells(server: &TestServer, sql: &str) -> Vec<Vec<(String, String)>> {
    let mut rows: Vec<Vec<(String, String)>> = server
        .client
        .simple_query(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error:?}"))
        .iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => {
                let mut cells: Vec<_> = row
                    .columns()
                    .iter()
                    .enumerate()
                    .map(|(at, column)| {
                        let value = row.get(at).unwrap_or("NULL").to_string();
                        (column.name().to_string(), value)
                    })
                    .collect();
                cells.sort();
                Some(cells)
            }
            _ => None,
        })
        .collect();
    rows.sort();
    rows
}

fn expected(rows: &[&[(&str, &str)]]) -> Vec<Vec<(String, String)>> {
    let mut rows: Vec<Vec<(String, String)>> = rows
        .iter()
        .map(|row| {
            let mut cells: Vec<_> = row
                .iter()
                .map(|(name, value)| ((*name).to_string(), (*value).to_string()))
                .collect();
            cells.sort();
            cells
        })
        .collect();
    rows.sort();
    rows
}

#[tokio::test]
async fn a_star_beside_an_entry_shows_bare_names() {
    let server = start().await;
    let first = [
        ("id", "1"),
        ("g", "x"),
        ("n", "3"),
        ("extra", "more"),
        ("rid", "10"),
        ("rg", "x"),
        ("name", "Ex"),
        ("z", "Ex"),
    ];
    let second = [
        ("id", "2"),
        ("g", "x"),
        ("n", "5"),
        ("extra", "NULL"),
        ("rid", "10"),
        ("rg", "x"),
        ("name", "Ex"),
        ("z", "Ex"),
    ];
    for sql in [
        format!("SELECT q.*, q.name AS z FROM ({JOINED}) q"),
        format!("WITH q AS ({JOINED}) SELECT q.*, q.name AS z FROM q"),
    ] {
        assert_eq!(
            cells(&server, &sql).await,
            expected(&[&first, &second]),
            "{sql}"
        );
    }
}

#[tokio::test]
async fn a_relation_above_reads_the_columns_by_name() {
    let server = start().await;
    for sql in [
        format!("SELECT p.name, p.id FROM (SELECT q.*, 1 AS z FROM ({JOINED}) q) p"),
        format!(
            "WITH q AS ({JOINED}), p AS (SELECT q.*, 1 AS z FROM q) SELECT p.name, p.id FROM p"
        ),
        format!("SELECT q.name, q.id FROM ({JOINED}) q WHERE q.n > 2 ORDER BY q.n"),
    ] {
        assert_eq!(
            cells(&server, &sql).await,
            expected(&[
                &[("name", "Ex"), ("id", "1")],
                &[("name", "Ex"), ("id", "2")]
            ]),
            "{sql}"
        );
    }
}

/// Both sides of a self-join hold each name, and neither value is lost.
#[tokio::test]
async fn a_name_of_both_sides_keeps_both_values() {
    let server = start().await;
    let sql = "SELECT q.*, 1 AS z FROM \
               (SELECT * FROM nj_t a JOIN nj_t b ON a.n + 2 = b.n) q";
    assert_eq!(
        cells(&server, sql).await,
        expected(&[&[
            ("id", "1"),
            ("id", "2"),
            ("g", "x"),
            ("g", "x"),
            ("n", "3"),
            ("n", "5"),
            ("extra", "more"),
            ("z", "1"),
        ]]),
        "{sql}"
    );
}

/// A set operation over the join is a relation like any other: a tail, a join
/// side, an aggregate and a write read its columns by name.
#[tokio::test]
async fn a_named_set_operation_gives_its_columns_to_every_reader() {
    let server = start().await;
    let union = format!("{JOINED} UNION {JOINED}");
    let both = [
        &[("name", "Ex"), ("id", "1")][..],
        &[("name", "Ex"), ("id", "2")],
    ];
    for sql in [
        format!("SELECT q.name, q.id FROM ({union}) q"),
        format!("SELECT q.name, q.id FROM ({union}) q CROSS JOIN nj_r s"),
        format!("SELECT p.name, p.id FROM (SELECT q.*, 1 AS z FROM ({union}) q) p"),
        format!("WITH q AS ({union}) SELECT a.name, b.id FROM q a JOIN q b ON a.id = b.id"),
    ] {
        assert_eq!(cells(&server, &sql).await, expected(&both), "{sql}");
    }

    let sql = format!("SELECT q.name, sum(q.n) AS s FROM ({union}) q GROUP BY q.name");
    assert_eq!(
        cells(&server, &sql).await,
        expected(&[&[("name", "Ex"), ("s", "8")]]),
        "{sql}"
    );

    let sql = format!("SELECT q.*, 1 AS z FROM ({union}) q WHERE q.id = 1");
    assert_eq!(
        cells(&server, &sql).await,
        expected(&[&[
            ("id", "1"),
            ("g", "x"),
            ("n", "3"),
            ("extra", "more"),
            ("rid", "10"),
            ("rg", "x"),
            ("name", "Ex"),
            ("z", "1"),
        ]]),
        "{sql}"
    );

    let beside = "SELECT *, t.n + 1 AS m FROM nj_t t JOIN nj_r r ON r.rg = t.g";
    let sql = format!("SELECT q.name, q.m FROM ({beside} UNION {beside}) q CROSS JOIN nj_r s");
    assert_eq!(
        cells(&server, &sql).await,
        expected(&[&[("name", "Ex"), ("m", "4")], &[("name", "Ex"), ("m", "6")]]),
        "{sql}"
    );

    for sql in [
        "CREATE COLLECTION nj_w (id INT PRIMARY KEY, name TEXT)".to_string(),
        format!("INSERT INTO nj_w (id, name) SELECT q.id, q.name FROM ({union}) q"),
    ] {
        server.exec(&sql).await.expect(&sql);
    }
    assert_eq!(
        cells(&server, "SELECT name, id FROM nj_w").await,
        expected(&both)
    );
}

/// A star over three nested joins shows bare names at every depth, and each
/// name keeps its own value.
#[tokio::test]
async fn a_star_over_nested_named_joins_shows_bare_names() {
    let server = start().await;
    for sql in [
        "CREATE COLLECTION nj_u (uid INT PRIMARY KEY, w TEXT)",
        "INSERT INTO nj_u (uid, w) VALUES (7, 'last')",
    ] {
        server.exec(sql).await.expect(sql);
    }
    let two = format!("SELECT * FROM ({JOINED} WHERE t.n = 3) o CROSS JOIN nj_u a");
    let sql = format!("SELECT * FROM ({two}) p CROSS JOIN nj_u b");
    assert_eq!(
        cells(&server, &sql).await,
        expected(&[&[
            ("id", "1"),
            ("g", "x"),
            ("n", "3"),
            ("extra", "more"),
            ("rid", "10"),
            ("rg", "x"),
            ("name", "Ex"),
            ("uid", "7"),
            ("w", "last"),
            ("uid", "7"),
            ("w", "last"),
        ]]),
        "{sql}"
    );
}

/// A name that two relations inside one side hold, and the other side too,
/// keeps its three values.
#[tokio::test]
async fn a_star_over_nested_joins_keeps_each_value_of_a_shared_name() {
    let server = start().await;
    for sql in [
        "CREATE COLLECTION ns_a",
        "CREATE COLLECTION ns_b",
        "CREATE COLLECTION ns_c",
        "CREATE COLLECTION ns_d",
        "INSERT INTO ns_a (id, g) VALUES ('a', 'ga')",
        "INSERT INTO ns_b (id, g) VALUES ('b', 'gb')",
        "INSERT INTO ns_c (id, g) VALUES ('c', 'gc')",
        "INSERT INTO ns_d (did, w) VALUES ('d', 'wd')",
    ] {
        server.exec(sql).await.expect(sql);
    }
    let inner = "SELECT * FROM ns_a CROSS JOIN ns_b";
    let two = format!("SELECT * FROM ({inner}) o CROSS JOIN ns_c");
    let shared = [
        ("id", "a"),
        ("g", "ga"),
        ("id", "b"),
        ("g", "gb"),
        ("id", "c"),
        ("g", "gc"),
    ];
    for sql in [two.clone(), format!("SELECT * FROM ({two}) p")] {
        assert_eq!(cells(&server, &sql).await, expected(&[&shared]), "{sql}");
    }

    let sql = format!("SELECT * FROM ({two}) p CROSS JOIN ns_d");
    let rows = cells(&server, &sql).await;
    assert_eq!(rows.len(), 1, "{sql}");
    for cell in expected(&[&shared]).concat() {
        assert!(rows[0].contains(&cell), "{sql}: {cell:?} in {rows:?}");
    }
    assert!(
        rows[0].contains(&("w".to_string(), "wd".to_string())),
        "{sql}"
    );
}
