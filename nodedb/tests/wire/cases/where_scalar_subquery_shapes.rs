// SPDX-License-Identifier: BUSL-1.1

//! A scalar subquery anywhere in a `WHERE` predicate: in arithmetic, under
//! `OR` and `NOT`, in `BETWEEN`, in a function call, under `IS NULL`.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scalar_subquery_reads_as_its_value_in_any_predicate() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION wss_r (id TEXT PRIMARY KEY, g TEXT, m INT) WITH (engine='document_strict')")
        .await
        .expect("create wss_r");
    server
        .exec("INSERT INTO wss_r (id, g, m) VALUES ('1', 'x', 1), ('2', 'y', 4)")
        .await
        .expect("fill wss_r");
    for engine in ["document_strict", "document_schemaless", "columnar", "kv"] {
        let t = format!("wss_{engine}");
        for sql in [
            format!(
                "CREATE COLLECTION {t} (id TEXT PRIMARY KEY, g TEXT, n INT) WITH (engine='{engine}')"
            ),
            format!(
                "INSERT INTO {t} (id, g, n) VALUES ('a', 'x', 1), ('b', 'y', 2), ('c', 'x', 3), ('d', 'z', 5)"
            ),
        ] {
            server.exec(&sql).await.expect(&sql);
        }
        let by_g = format!("(SELECT max(m) FROM wss_r WHERE wss_r.g = {t}.g)");
        for (predicate, expected) in [
            (
                "n > (SELECT count(*) FROM wss_r) - 1".to_string(),
                vec!["b", "c", "d"],
            ),
            (format!("n > {by_g} - 1"), vec!["a", "c"]),
            (
                "n = 1 OR n > (SELECT max(m) FROM wss_r)".to_string(),
                vec!["a", "d"],
            ),
            (
                "n BETWEEN (SELECT min(m) FROM wss_r) + 1 AND (SELECT max(m) FROM wss_r)"
                    .to_string(),
                vec!["b", "c"],
            ),
            (
                "abs((SELECT max(m) FROM wss_r) - n) < 2".to_string(),
                vec!["c", "d"],
            ),
            (format!("{by_g} IS NULL"), vec!["d"]),
            (
                "NOT (n > (SELECT count(*) FROM wss_r))".to_string(),
                vec!["a", "b"],
            ),
            (format!("coalesce({by_g}, 0) = 0"), vec!["d"]),
            // A subquery of no rows is NULL. It removes no row by itself.
            (
                "n = 1 OR n > (SELECT m FROM wss_r WHERE id = 'none')".to_string(),
                vec!["a"],
            ),
        ] {
            let sql = format!("SELECT id FROM {t} WHERE {predicate} ORDER BY id");
            assert_eq!(
                server.query_text(&sql).await.expect(&sql),
                expected,
                "{sql}"
            );
        }
    }
}

/// A search plan holds no joined subquery value. The refusal names that limit,
/// and never the working name of the joined relation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_text_search_beside_a_scalar_subquery_is_refused_by_name() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION wst (id TEXT PRIMARY KEY, body TEXT, n INT) WITH (engine='document_strict')",
        "CREATE SEARCH INDEX ON wst FIELDS body ANALYZER 'english'",
        "INSERT INTO wst (id, body, n) VALUES ('a', 'red apple', 1), ('b', 'green apple', 5)",
    ] {
        server.exec(sql).await.expect(sql);
    }
    for predicate in [
        "n > (SELECT min(n) FROM wst)",
        "(n = 1 OR n > (SELECT count(*) FROM wst) - 3)",
        "(SELECT max(n) FROM wst) IS NULL",
    ] {
        for sql in [
            format!("SELECT id FROM wst WHERE text_match(body, 'apple') AND {predicate}"),
            format!("SELECT id FROM wst WHERE {predicate} AND text_match(body, 'apple')"),
        ] {
            server
                .expect_error(&sql, "a WHERE subquery over a WHERE-clause TextSearch")
                .await;
        }
    }
}
