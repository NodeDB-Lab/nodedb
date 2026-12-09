// SPDX-License-Identifier: BUSL-1.1

//! Wire regression coverage for issue #564:
//! `ANY`, `SOME`, and `ALL` over a subquery in expression positions (`SELECT`
//! list, `CASE`, `OR` / `IS FALSE` in `WHERE`, and `HAVING`), including 0-row,
//! 1-row, multi-row, `[NULL]`, NULL LHS, correlated subqueries, array/vector
//! subquery projection rejection, and all four core engines (`document_strict`,
//! `document_schemaless`, `columnar`, and `kv`).

use tokio_postgres::SimpleQueryMessage;

use crate::harness::TestServer;

async fn exec_ok(srv: &TestServer, sql: &str) {
    srv.exec(sql)
        .await
        .unwrap_or_else(|e| panic!("SQL failed: {e}\nquery: {sql}"));
}

/// Execute `sql` returning rows as `Vec<Vec<Option<String>>>` where booleans
/// `"t"`/`"f"` normalize to `"true"`/`"false"` and SQL `NULL` stays `None`.
async fn query_cells(srv: &TestServer, sql: &str) -> Vec<Vec<Option<String>>> {
    let msgs = srv
        .client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("query failed: {e:?}\nquery: {sql}"));
    msgs.into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(row) => Some(
                (0..row.len())
                    .map(|i| {
                        row.get(i).map(|s| match s {
                            "t" => "true".to_string(),
                            "f" => "false".to_string(),
                            other => other.to_string(),
                        })
                    })
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

fn s(val: &str) -> Option<String> {
    Some(val.to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quantified_subquery_in_select_case_where_and_having_564() {
    let srv = TestServer::start().await;

    for ddl in [
        "CREATE COLLECTION sub_empty (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
        "CREATE COLLECTION sub_one (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
        "CREATE COLLECTION sub_many (id TEXT PRIMARY KEY, k TEXT, n INT) WITH (engine='document_strict')",
        "CREATE COLLECTION sub_null (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
        "CREATE COLLECTION ds (id TEXT PRIMARY KEY, k TEXT, n INT, tags ARRAY) WITH (engine='document_strict')",
        "CREATE COLLECTION ss",
        "CREATE COLLECTION cs (id TEXT PRIMARY KEY, k TEXT, n INT, tags ARRAY, vec VECTOR(2)) WITH (engine='columnar')",
        "CREATE COLLECTION ks (key TEXT PRIMARY KEY, k TEXT, n INT, tags ARRAY) WITH (engine='kv')",
    ] {
        exec_ok(&srv, ddl).await;
    }

    exec_ok(&srv, "INSERT INTO sub_one (id, n) VALUES ('o1', 10)").await;
    exec_ok(
        &srv,
        "INSERT INTO sub_many (id, k, n) VALUES ('m1', 'g1', 10), ('m2', 'g1', 20), ('m3', 'g2', 30)",
    )
    .await;
    exec_ok(&srv, "INSERT INTO sub_null (id, n) VALUES ('n1', NULL)").await;

    // 1. Constant / FROM-less SELECT-list repros: 0-row, 1-row, >1 row, NULLs
    assert_eq!(
        query_cells(
            &srv,
            "SELECT \
             10 = ANY (SELECT n FROM sub_many), \
             25 = SOME (SELECT n FROM sub_many), \
             25 > ALL (SELECT n FROM sub_many), \
             10 = ANY (SELECT n FROM sub_one), \
             10 = ALL (SELECT n FROM sub_one), \
             10 = ANY (SELECT n FROM sub_empty), \
             10 = ALL (SELECT n FROM sub_empty), \
             NULL::int = ANY (SELECT n FROM sub_empty), \
             NULL::int = ALL (SELECT n FROM sub_empty), \
             10 = ANY (SELECT n FROM sub_null), \
             10 = ALL (SELECT n FROM sub_null)"
        )
        .await,
        vec![vec![
            s("true"),
            s("false"),
            s("false"),
            s("true"),
            s("true"),
            s("false"),
            s("true"),
            s("false"),
            s("true"),
            None,
            None,
        ]]
    );

    // Populate peer engines for SELECT, CASE, non-conjunct WHERE, and HAVING tests.
    exec_ok(
        &srv,
        "INSERT INTO ds (id, k, n, tags) VALUES \
         ('a', 'g1', 10, ARRAY['x']), \
         ('b', 'g1', 20, ARRAY['y']), \
         ('c', 'g2', 35, ARRAY['z']), \
         ('d', 'g3', NULL, ARRAY['w'])",
    )
    .await;
    exec_ok(
        &srv,
        "INSERT INTO ss (id, k, n) VALUES \
         ('a', 'g1', 10), ('b', 'g1', 20), ('c', 'g2', 35), ('d', 'g3', NULL)",
    )
    .await;
    exec_ok(
        &srv,
        "INSERT INTO cs (id, k, n, tags, vec) VALUES \
         ('a', 'g1', 10, ARRAY['x'], ARRAY[1.0, 2.0]), \
         ('b', 'g1', 20, ARRAY['y'], ARRAY[3.0, 4.0]), \
         ('c', 'g2', 35, ARRAY['z'], ARRAY[5.0, 6.0]), \
         ('d', 'g3', NULL, ARRAY['w'], ARRAY[7.0, 8.0])",
    )
    .await;
    exec_ok(
        &srv,
        "INSERT INTO ks (key, k, n, tags) VALUES \
         ('a', 'g1', 10, ARRAY['x']), \
         ('b', 'g1', 20, ARRAY['y']), \
         ('c', 'g2', 35, ARRAY['z']), \
         ('d', 'g3', NULL, ARRAY['w'])",
    )
    .await;

    for (tbl, key) in [("ds", "id"), ("ss", "id"), ("cs", "id"), ("ks", "key")] {
        // 2. SELECT-list uncorrelated + CASE + correlated across all engines
        let rows = query_cells(
            &srv,
            &format!(
                "SELECT {key}, \
                 n = ANY (SELECT n FROM sub_many), \
                 n > ALL (SELECT n FROM sub_many), \
                 CASE WHEN n = SOME (SELECT n FROM sub_many WHERE sub_many.k = {tbl}.k) \
                      THEN 'hit' ELSE 'miss' END \
                 FROM {tbl} ORDER BY {key}"
            ),
        )
        .await;
        assert_eq!(
            rows,
            vec![
                vec![s("a"), s("true"), s("false"), s("hit")],
                vec![s("b"), s("true"), s("false"), s("hit")],
                vec![s("c"), s("false"), s("true"), s("miss")],
                vec![s("d"), None, None, s("miss")],
            ],
            "{tbl} SELECT/CASE quantified"
        );

        // 3. Correlated empty subquery in SELECT list: g3 has no rows in sub_many
        let empty_corr = query_cells(
            &srv,
            &format!(
                "SELECT {key}, \
                 n = ANY (SELECT n FROM sub_many WHERE sub_many.k = {tbl}.k), \
                 n = ALL (SELECT n FROM sub_many WHERE sub_many.k = {tbl}.k) \
                 FROM {tbl} WHERE {key} IN ('c', 'd') ORDER BY {key}"
            ),
        )
        .await;
        assert_eq!(
            empty_corr,
            vec![
                vec![s("c"), s("false"), s("false")],
                vec![s("d"), s("false"), s("true")],
            ],
            "{tbl} correlated empty SELECT list"
        );

        // 4. Correlated ungrouped aggregate with HAVING inside ANY/ALL
        let agg_having = query_cells(
            &srv,
            &format!(
                "SELECT {key}, \
                 n = ANY (SELECT count(*) * 10 FROM sub_many WHERE sub_many.k = {tbl}.k HAVING count(*) > 1), \
                 n = ALL (SELECT count(*) FROM sub_many WHERE sub_many.k = {tbl}.k HAVING count(*) > 1) \
                 FROM {tbl} WHERE {key} IN ('b', 'c', 'd') ORDER BY {key}"
            ),
        )
        .await;
        assert_eq!(
            agg_having,
            vec![
                vec![s("b"), s("true"), s("false")],
                vec![s("c"), s("false"), s("true")],
                vec![s("d"), s("false"), s("true")],
            ],
            "{tbl} correlated ungrouped aggregate HAVING"
        );

        // 5. Non-conjunct WHERE: OR / IS FALSE / CASE
        let or_ids = srv
            .query_text(&format!(
                "SELECT {key} FROM {tbl} \
                 WHERE {key} = 'c' OR n = ANY (SELECT n FROM sub_many WHERE sub_many.k = {tbl}.k) \
                 ORDER BY {key}"
            ))
            .await
            .expect("WHERE OR quantified");
        assert_eq!(or_ids, vec!["a", "b", "c"], "{tbl} WHERE OR");

        let is_false_ids = srv
            .query_text(&format!(
                "SELECT {key} FROM {tbl} \
                 WHERE (n = ANY (SELECT n FROM sub_many)) IS FALSE \
                 ORDER BY {key}"
            ))
            .await
            .expect("WHERE IS FALSE quantified");
        assert_eq!(is_false_ids, vec!["c"], "{tbl} WHERE IS FALSE");

        let case_where_ids = srv
            .query_text(&format!(
                "SELECT {key} FROM {tbl} \
                 WHERE CASE WHEN {key} IN ('a', 'c') \
                            THEN n = ANY (SELECT n FROM sub_many) \
                            ELSE false END \
                 ORDER BY {key}"
            ))
            .await
            .expect("WHERE CASE quantified");
        assert_eq!(case_where_ids, vec!["a"], "{tbl} WHERE CASE");

        // 6. HAVING quantified subqueries (uncorrelated, correlated, aliased group key)
        let having_rows = query_cells(
            &srv,
            &format!(
                "SELECT k AS grp, MAX(n) AS top_n FROM {tbl} \
                 GROUP BY k \
                 HAVING k = ANY (SELECT k FROM sub_many) \
                    AND MAX(n) > ALL (SELECT n FROM sub_one WHERE sub_one.n < 15) \
                 ORDER BY grp"
            ),
        )
        .await;
        assert_eq!(
            having_rows,
            vec![vec![s("g1"), s("20")], vec![s("g2"), s("35")],],
            "{tbl} HAVING quantified"
        );

        let corr_having = query_cells(
            &srv,
            &format!(
                "SELECT k, COUNT(*) FROM {tbl} \
                 GROUP BY k \
                 HAVING COUNT(*) = ANY (SELECT COUNT(*) FROM sub_many WHERE sub_many.k = {tbl}.k) \
                 ORDER BY k"
            ),
        )
        .await;
        assert_eq!(
            corr_having,
            vec![vec![s("g1"), s("2")], vec![s("g2"), s("1")]],
            "{tbl} correlated HAVING quantified"
        );
    }

    // 7. Reject scalar <op> ANY|ALL over Array / Vector subquery projections, and ungrouped HAVING 42803
    for bad_sql in [
        "SELECT 1 = ANY (SELECT ARRAY[1, 2])",
        "SELECT 'x' = ANY (SELECT tags FROM ds)",
        "SELECT 'x' = ANY (SELECT tags FROM cs)",
        "SELECT 'x' = ALL (SELECT tags FROM ks)",
        "SELECT 1 = ANY (SELECT vec FROM cs)",
        "SELECT k, COUNT(*) FROM ds GROUP BY k HAVING n = ANY (SELECT n FROM sub_many)",
    ] {
        let err = srv.exec(bad_sql).await.expect_err(bad_sql);
        assert!(!err.is_empty(), "expected error for `{bad_sql}`");
    }
}
