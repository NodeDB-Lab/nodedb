// SPDX-License-Identifier: BUSL-1.1

//! `y.*` over a join emits the columns of `y` by position in a set
//! operation, and by bare name in a derived table with a tail or a computed
//! column beside the star.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_star_of_one_side_names_its_columns_in_branches_and_tails() {
    let server = TestServer::start().await;
    for engine in ["document_strict", "document_schemaless", "columnar", "kv"] {
        let (t, u) = (format!("jbt_{engine}"), format!("jbu_{engine}"));
        for sql in [
            format!(
                "CREATE COLLECTION {t} (id INT PRIMARY KEY, k TEXT, n INT) WITH (engine='{engine}')"
            ),
            format!(
                "CREATE COLLECTION {u} (id INT PRIMARY KEY, k TEXT, n INT) WITH (engine='{engine}')"
            ),
            format!("INSERT INTO {t} (id, k, n) VALUES (1, 'a', 1), (2, 'b', 2), (3, 'b', 3)"),
            format!("INSERT INTO {u} (id, k, n) VALUES (1, 'p', 10), (2, 'q', 20), (4, NULL, 40)"),
        ] {
            server.exec(&sql).await.expect(&sql);
        }
        let join = format!("FROM {t} x JOIN {u} y ON x.id = y.id");
        let star = format!("SELECT y.* {join}");
        for (sql, expected) in [
            (
                format!("SELECT id, n FROM (SELECT * FROM {u} UNION {star}) q ORDER BY 1"),
                vec![vec!["1", "10"], vec!["2", "20"], vec!["4", "40"]],
            ),
            (
                format!("SELECT id, k FROM (SELECT * FROM {u} EXCEPT {star}) q"),
                vec![vec!["4", ""]],
            ),
            (
                format!("SELECT count(*) FROM (SELECT * FROM {u} INTERSECT {star}) q"),
                vec![vec!["2"]],
            ),
            (
                format!("SELECT count(*), sum(n) FROM ({star} UNION SELECT * FROM {u}) q"),
                vec![vec!["3", "70"]],
            ),
            (
                format!(
                    "SELECT q.k FROM (SELECT DISTINCT y.* FROM {t} x JOIN {u} y ON x.id <> y.id) q \
                     ORDER BY 1"
                ),
                vec![vec!["p"], vec!["q"], vec![""]],
            ),
            (
                format!("SELECT q.n, q.m FROM (SELECT y.*, 1 AS m {join}) q ORDER BY 1"),
                vec![vec!["10", "1"], vec!["20", "1"]],
            ),
            (
                format!("SELECT q.n, q.m FROM (SELECT y.*, upper(x.k) AS m {join}) q ORDER BY 1"),
                vec![vec!["10", "A"], vec!["20", "B"]],
            ),
            (
                format!(
                    "SELECT q.n, q.m FROM \
                     (SELECT y.*, x.k AS m {join} ORDER BY y.id DESC LIMIT 1) q"
                ),
                vec![vec!["20", "b"]],
            ),
            (
                format!(
                    "SELECT q.n, q.r FROM \
                     (SELECT y.*, row_number() OVER (ORDER BY y.n DESC) AS r {join}) q ORDER BY 2"
                ),
                vec![vec!["20", "1"], vec!["10", "2"]],
            ),
            (
                format!(
                    "WITH q AS ({star}), r AS (SELECT * FROM q UNION SELECT * FROM {u}) \
                     SELECT count(*), sum(n) FROM r"
                ),
                vec![vec!["3", "70"]],
            ),
            (
                format!(
                    "SELECT id FROM (SELECT * FROM {u} UNION SELECT id, k, n FROM {u}) q ORDER BY 1"
                ),
                vec![vec!["1"], vec!["2"], vec!["4"]],
            ),
        ] {
            assert_eq!(
                server.query_rows(&sql).await.expect(&sql),
                expected,
                "{engine}: {sql}"
            );
        }
        // The two branches read as whole rows, so a common row appears once.
        let whole = format!("SELECT * FROM {u} UNION {star}");
        assert_eq!(server.query_rows(&whole).await.expect(&whole).len(), 3);
        // A closed relation orders by position. A schemaless one has none.
        let sorted =
            format!("SELECT x.k, y.* {join} UNION SELECT k, id, k, n FROM {t} ORDER BY 1, 4");
        match server.query_rows(&sorted).await {
            Ok(rows) => assert_eq!(
                rows,
                vec![
                    vec!["a", "1", "a", "1"],
                    vec!["a", "1", "p", "10"],
                    vec!["b", "2", "b", "2"],
                    vec!["b", "3", "b", "3"],
                    vec!["b", "2", "q", "20"],
                ],
                "{engine}: {sorted}"
            ),
            Err(error) => {
                assert_eq!(engine, "document_schemaless", "{sorted}: {error}");
                assert!(error.contains("0A000"), "{sorted}: {error}");
            }
        }
    }
}

/// Branches that star one join of schemaless relations pair by relation and
/// column, so the statement shows every value. Another order of the relations
/// does not pair. No catalog says which relation holds the undeclared `n`, so
/// a read by that name is ambiguous, and the error names the repair.
#[tokio::test]
async fn whole_rows_of_one_schemaless_join_pair_across_branches() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION wj_t",
        "CREATE COLLECTION wj_r",
        "INSERT INTO wj_t (id, g, n) VALUES ('1', 'x', 3), ('2', 'x', 5)",
        "INSERT INTO wj_r (id, g) VALUES ('10', 'x')",
    ] {
        server.exec(sql).await.expect(sql);
    }
    let join = "SELECT * FROM wj_t t JOIN wj_r r ON r.g = t.g";
    for (sql, rows) in [
        (format!("{join} UNION ALL {join}"), 4),
        (format!("{join} UNION {join}"), 2),
        (format!("{join} INTERSECT {join}"), 2),
        (format!("{join} EXCEPT {join} WHERE t.n = 3"), 1),
    ] {
        let found = server.query_rows(&sql).await.expect(&sql);
        assert_eq!(found.len(), rows, "{sql}: {found:?}");
        for row in &found {
            assert_eq!(row.len(), 5, "{sql}: {row:?}");
            assert!(row.iter().any(|value| value == "10"), "{sql}: {row:?}");
        }
    }
    let turned = "SELECT * FROM wj_r r JOIN wj_t t ON r.g = t.g";
    let sql = format!("{join} UNION ALL {turned}");
    let error = server.query_rows(&sql).await.expect_err(&sql);
    assert!(error.contains("0A000"), "{sql}: {error}");

    let sql = format!("SELECT q.n FROM ({join} UNION ALL {join}) q");
    let error = server.query_rows(&sql).await.expect_err(&sql);
    assert!(error.contains("42702"), "{sql}: {error}");
    assert!(error.contains("SELECT t.n AS n"), "{sql}: {error}");

    let named = "SELECT t.n AS n FROM wj_t t JOIN wj_r r ON r.g = t.g";
    let sql = format!("SELECT q.n FROM ({named} UNION ALL {named}) q WHERE q.n = 5");
    assert_eq!(
        server.query_rows(&sql).await.expect(&sql),
        vec![vec!["5"], vec!["5"]],
        "{sql}"
    );
}
