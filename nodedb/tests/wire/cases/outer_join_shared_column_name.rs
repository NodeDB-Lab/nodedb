// SPDX-License-Identifier: BUSL-1.1

//! An unmatched row of an outer join reads NULL for every column of the missing
//! side, also when the other side has a column of the same name.

use crate::harness::TestServer;

const ENGINES: [&str; 4] = ["document_strict", "document_schemaless", "columnar", "kv"];

async fn people_and_books(server: &TestServer, engine: &str) -> (String, String) {
    let (people, books) = (format!("ojp_{engine}"), format!("ojb_{engine}"));
    for sql in [
        format!(
            "CREATE COLLECTION {people} (id INT PRIMARY KEY, name TEXT) WITH (engine='{engine}')"
        ),
        format!(
            "CREATE COLLECTION {books} (id INT PRIMARY KEY, tid INT, name TEXT) WITH (engine='{engine}')"
        ),
        format!("INSERT INTO {people} (id, name) VALUES (1, 'ali'), (2, 'siti')"),
        format!("INSERT INTO {books} (id, tid, name) VALUES (7, 1, 'buku'), (8, 9, 'kamus')"),
    ] {
        server.exec(&sql).await.expect(&sql);
    }
    (people, books)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unmatched_row_never_reads_the_other_side() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let (p, b) = people_and_books(&server, engine).await;
        let left = format!("FROM {p} x LEFT JOIN {b} y ON x.id = y.tid");
        let right = format!("FROM {p} x RIGHT JOIN {b} y ON x.id = y.tid");
        let full = format!("FROM {p} x FULL JOIN {b} y ON x.id = y.tid");
        let none = format!("FROM {p} x LEFT JOIN {b} y ON x.id = y.tid AND y.id > 90");
        for (sql, expected) in [
            (
                format!("SELECT DISTINCT y.name {left} ORDER BY y.name"),
                vec![vec!["buku"], vec![""]],
            ),
            (
                format!("SELECT y.name, 1 AS one {left} ORDER BY x.id"),
                vec![vec!["buku", "1"], vec!["", "1"]],
            ),
            (
                format!("SELECT y.name, row_number() OVER (ORDER BY x.id) {left} ORDER BY x.id"),
                vec![vec!["buku", "1"], vec!["", "2"]],
            ),
            (
                format!("SELECT x.name, 1 AS one {right} ORDER BY y.id"),
                vec![vec!["ali", "1"], vec!["", "1"]],
            ),
            (
                format!("SELECT DISTINCT x.name, y.name {full} ORDER BY 1, 2"),
                vec![vec!["ali", "buku"], vec!["siti", ""], vec!["", "kamus"]],
            ),
            // No row of the page has a key of the missing side.
            (format!("SELECT DISTINCT y.name {none}"), vec![vec![""]]),
        ] {
            assert_eq!(
                server.query_rows(&sql).await.expect(&sql),
                expected,
                "{engine}: {sql}"
            );
        }
    }
}

/// The alias of a derived table is no join side, so its columns still read the
/// names the inner star gives them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_derived_join_star_keeps_its_names() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let (p, b) = people_and_books(&server, engine).await;
        let sql = format!(
            "SELECT DISTINCT d.tid, 1 AS one FROM \
             (SELECT * FROM {p} x JOIN {b} y ON x.id = y.tid) d"
        );
        assert_eq!(
            server.query_rows(&sql).await.expect(&sql),
            vec![vec!["1", "1"]],
            "{engine}"
        );
    }
}
