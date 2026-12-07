// SPDX-License-Identifier: BUSL-1.1

//! Wire regression coverage for issue #556:
//! Quantified subquery comparisons (`<expr> <op> ANY|SOME|ALL (SELECT ...)` and
//! negated `NOT (...)`) across `SELECT`, `UPDATE`, and `DELETE` on
//! `document_strict`, `document_schemaless`, `columnar`, and `kv`, including
//! empty subqueries, 3-valued NULL semantics, correlated subqueries,
//! ungrouped aggregate subqueries, and non-subquery `ANY/ALL (ARRAY[...])`.

use crate::harness::TestServer;
use tokio_postgres::SimpleQueryMessage;

async fn exec_ok(srv: &TestServer, sql: &str) {
    srv.exec(sql)
        .await
        .unwrap_or_else(|e| panic!("SQL failed: {e}\nquery: {sql}"));
}

async fn affected(srv: &TestServer, sql: &str) -> u64 {
    let msgs = srv
        .client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("SQL failed: {e:?}\nquery: {sql}"));
    msgs.iter()
        .find_map(|m| match m {
            SimpleQueryMessage::CommandComplete(n) => Some(*n),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no command tag for `{sql}`"))
}

async fn text_ids(srv: &TestServer, sql: &str) -> Vec<String> {
    srv.query_text(sql)
        .await
        .unwrap_or_else(|e| panic!("query failed: {e}\nquery: {sql}"))
}

async fn pair_rows(srv: &TestServer, sql: &str) -> Vec<(String, String)> {
    srv.query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("query failed: {e}\nquery: {sql}"))
        .into_iter()
        .map(|row| (row[0].clone(), row[1].clone()))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quantified_subquery_select_all_engines_null_3vl_and_arrays() {
    let srv = TestServer::start().await;

    for ddl in [
        "CREATE COLLECTION sub_ref (id TEXT PRIMARY KEY, score INT) WITH (engine='document_strict')",
        "CREATE COLLECTION null_ref (id TEXT PRIMARY KEY, score INT) WITH (engine='document_strict')",
        "CREATE COLLECTION col_inner (id TEXT PRIMARY KEY, n INT, score INT) WITH (engine='columnar')",
        "CREATE COLLECTION ds (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
        "CREATE COLLECTION ss",
        "CREATE COLLECTION cs (id TEXT PRIMARY KEY, n INT) WITH (engine='columnar')",
        "CREATE COLLECTION ks (key TEXT PRIMARY KEY, n INT) WITH (engine='kv')",
        "CREATE COLLECTION ds_null (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
        "CREATE COLLECTION ss_null",
    ] {
        exec_ok(&srv, ddl).await;
    }

    exec_ok(
        &srv,
        "INSERT INTO sub_ref (id, score) VALUES ('a', 10), ('B', 20)",
    )
    .await;
    exec_ok(
        &srv,
        "INSERT INTO null_ref (id, score) VALUES ('p1', 10), ('p2', NULL)",
    )
    .await;
    exec_ok(
        &srv,
        "INSERT INTO col_inner (id, n, score) VALUES ('s1', 999, 15)",
    )
    .await;
    exec_ok(
        &srv,
        "INSERT INTO ds_null (id, n) VALUES ('r1', 10), ('r2', 30), ('r3', NULL)",
    )
    .await;
    exec_ok(
        &srv,
        "INSERT INTO ss_null (id, n) VALUES ('r1', 10), ('r2', 30), ('r3', NULL)",
    )
    .await;
    exec_ok(&srv, "INSERT INTO ss_null (id) VALUES ('r4')").await;

    for (tbl, key) in [("ds", "id"), ("ss", "id"), ("cs", "id"), ("ks", "key")] {
        exec_ok(
            &srv,
            &format!("INSERT INTO {tbl} ({key}, n) VALUES ('a', 10), ('b', 20), ('c', 30)"),
        )
        .await;

        let cases = [
            // = ANY / = SOME / <> ALL with bare, parenthesized, and expression LHS
            (
                format!("({key}) = ANY ((SELECT id FROM sub_ref))"),
                vec!["a"],
            ),
            (
                format!("lower({key}) = SOME (SELECT lower(id) FROM sub_ref)"),
                vec!["a", "b"],
            ),
            (
                format!("({key}) <> ALL (SELECT id FROM sub_ref)"),
                vec!["b", "c"],
            ),
            (
                format!("lower({key}) <> ALL (SELECT lower(id) FROM sub_ref)"),
                vec!["c"],
            ),
            (
                "n != ALL (SELECT score FROM sub_ref)".to_string(),
                vec!["c"],
            ),
            // Inequality ANY / SOME / ALL operators
            (
                "n > ANY (SELECT score FROM sub_ref)".to_string(),
                vec!["b", "c"],
            ),
            (
                "n >= SOME (SELECT score FROM sub_ref)".to_string(),
                vec!["a", "b", "c"],
            ),
            ("n < ANY (SELECT score FROM sub_ref)".to_string(), vec!["a"]),
            (
                "n <= ANY (SELECT score FROM sub_ref)".to_string(),
                vec!["a", "b"],
            ),
            (
                "n <> ANY (SELECT score FROM sub_ref WHERE id = 'a')".to_string(),
                vec!["b", "c"],
            ),
            ("n > ALL (SELECT score FROM sub_ref)".to_string(), vec!["c"]),
            (
                "n >= ALL (SELECT score FROM sub_ref)".to_string(),
                vec!["b", "c"],
            ),
            (
                "n < ALL (SELECT score FROM sub_ref WHERE id = 'B')".to_string(),
                vec!["a"],
            ),
            (
                "n <= ALL (SELECT score FROM sub_ref)".to_string(),
                vec!["a"],
            ),
            (
                "n = ALL (SELECT score FROM sub_ref WHERE id = 'a')".to_string(),
                vec!["a"],
            ),
            ("n = ALL (SELECT score FROM sub_ref)".to_string(), vec![]),
            // Arbitrary scalar LHS expressions and constants
            (
                "n + 1 > ANY (SELECT score FROM sub_ref)".to_string(),
                vec!["a", "b", "c"],
            ),
            (
                "n - 5 > ALL (SELECT score FROM sub_ref)".to_string(),
                vec!["c"],
            ),
            (
                "25 > ANY (SELECT score FROM sub_ref)".to_string(),
                vec!["a", "b", "c"],
            ),
            ("5 > ANY (SELECT score FROM sub_ref)".to_string(), vec![]),
            // Negated NOT (...)
            (
                "NOT (n > ANY (SELECT score FROM sub_ref))".to_string(),
                vec!["a"],
            ),
            (
                "NOT (n <= ALL (SELECT score FROM sub_ref))".to_string(),
                vec!["b", "c"],
            ),
            (
                format!("NOT ({key} = ANY (SELECT id FROM sub_ref))"),
                vec!["b", "c"],
            ),
            (
                format!("NOT ({key} <> ALL (SELECT id FROM sub_ref))"),
                vec!["a"],
            ),
            // Non-subquery ANY/ALL (ARRAY[...]) must stay functional
            ("n = ANY (ARRAY[10, 30])".to_string(), vec!["a", "c"]),
            ("n > ALL (ARRAY[5, 15])".to_string(), vec!["b", "c"]),
            ("NOT (n = ANY (ARRAY[10, 30]))".to_string(), vec!["b"]),
        ];

        for (pred, expected) in cases {
            let sql = format!("SELECT {key} FROM {tbl} WHERE {pred} ORDER BY {key}");
            assert_eq!(text_ids(&srv, &sql).await, expected, "{tbl}: {pred}");
        }
    }

    // Empty subquery: ANY -> 0 rows; ALL -> every row including NULL LHS.
    for pred in [
        "n > ANY (SELECT score FROM sub_ref WHERE score > 999)",
        "n = SOME (SELECT score FROM sub_ref WHERE score > 999)",
    ] {
        let sql = format!("SELECT id FROM ds_null WHERE {pred} ORDER BY id");
        assert!(text_ids(&srv, &sql).await.is_empty(), "{pred}");
    }
    for pred in [
        "n > ALL (SELECT score FROM sub_ref WHERE score > 999)",
        "n + 0 <= ALL (SELECT score FROM sub_ref WHERE score > 999)",
        "n <> ALL (SELECT score FROM sub_ref WHERE score > 999)",
    ] {
        let sql = format!("SELECT id FROM ds_null WHERE {pred} ORDER BY id");
        assert_eq!(text_ids(&srv, &sql).await, vec!["r1", "r2", "r3"], "{pred}");
    }
    assert_eq!(
        text_ids(
            &srv,
            "SELECT id FROM ss_null WHERE n > ALL (SELECT score FROM sub_ref WHERE score > 999) ORDER BY id"
        )
        .await,
        vec!["r1", "r2", "r3", "r4"]
    );

    // NULL inside subquery: ANY matches true values, ALL excludes all rows.
    assert_eq!(
        text_ids(
            &srv,
            "SELECT id FROM ds_null WHERE n > ANY (SELECT score FROM null_ref) ORDER BY id"
        )
        .await,
        vec!["r2"]
    );
    assert_eq!(
        text_ids(
            &srv,
            "SELECT id FROM ds_null WHERE n = SOME (SELECT score FROM null_ref) ORDER BY id"
        )
        .await,
        vec!["r1"]
    );
    for pred in [
        "n > ALL (SELECT score FROM null_ref)",
        "n <= ALL (SELECT score FROM null_ref)",
        "n <> ALL (SELECT score FROM null_ref)",
        "n + 0 <> ALL (SELECT score FROM null_ref)",
        "NOT (n = ANY (SELECT score FROM null_ref))",
    ] {
        let sql = format!("SELECT id FROM ds_null WHERE {pred} ORDER BY id");
        assert!(text_ids(&srv, &sql).await.is_empty(), "{pred}");
    }

    // NULL / missing LHS vs non-empty no-NULL subquery (plus columnar isolation check).
    assert_eq!(
        text_ids(
            &srv,
            "SELECT id FROM ds_null WHERE n > ALL (SELECT score FROM sub_ref) ORDER BY id"
        )
        .await,
        vec!["r2"]
    );
    assert_eq!(
        text_ids(
            &srv,
            "SELECT id FROM ds_null WHERE n <= ALL (SELECT score FROM sub_ref) ORDER BY id"
        )
        .await,
        vec!["r1"]
    );
    assert_eq!(
        text_ids(
            &srv,
            "SELECT id FROM ds_null WHERE n <> ALL (SELECT score FROM sub_ref) ORDER BY id"
        )
        .await,
        vec!["r2"]
    );
    assert_eq!(
        text_ids(
            &srv,
            "SELECT id FROM ss_null WHERE n > ALL (SELECT score FROM col_inner) ORDER BY id"
        )
        .await,
        vec!["r2"]
    );

    // Ungrouped aggregate subqueries (including empty HAVING on ALL).
    assert_eq!(
        text_ids(
            &srv,
            "SELECT id FROM ds_null WHERE n > ANY (SELECT max(score) FROM sub_ref) ORDER BY id"
        )
        .await,
        vec!["r2"]
    );
    assert_eq!(
        text_ids(
            &srv,
            "SELECT id FROM ds_null WHERE n >= ALL (SELECT min(score) FROM sub_ref) ORDER BY id"
        )
        .await,
        vec!["r1", "r2"]
    );
    assert_eq!(
        text_ids(
            &srv,
            "SELECT id FROM ds_null WHERE n > ALL (SELECT max(score) FROM sub_ref HAVING count(*) > 99) ORDER BY id"
        )
        .await,
        vec!["r1", "r2", "r3"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quantified_subquery_correlated() {
    let srv = TestServer::start().await;

    for ddl in [
        "CREATE COLLECTION corr_l (id TEXT PRIMARY KEY, grp TEXT, n INT) WITH (engine='document_strict')",
        "CREATE COLLECTION corr_r (id TEXT PRIMARY KEY, grp TEXT, v INT) WITH (engine='document_strict')",
        "CREATE COLLECTION corr_l_open",
        "CREATE COLLECTION corr_r_col (id TEXT PRIMARY KEY, grp TEXT, n INT, v INT) WITH (engine='columnar')",
    ] {
        exec_ok(&srv, ddl).await;
    }

    exec_ok(
        &srv,
        "INSERT INTO corr_l (id, grp, n) VALUES \
         ('x1', 'g1', 10), ('x2', 'g1', 30), ('x3', 'g2', 5), ('x4', 'g3', NULL), ('x5', 'g4', 1)",
    )
    .await;
    exec_ok(
        &srv,
        "INSERT INTO corr_r (id, grp, v) VALUES \
         ('y1', 'g1', 15), ('y2', 'g1', 25), ('y3', 'g2', 10), ('y4', 'g2', NULL)",
    )
    .await;
    exec_ok(
        &srv,
        "INSERT INTO corr_l_open (id, grp, n) VALUES ('x1', 'g1', 10), ('x2', 'g1', 30), ('x4', 'g2', 5)",
    )
    .await;
    exec_ok(
        &srv,
        "INSERT INTO corr_l_open (id, grp) VALUES ('x3', 'g1')",
    )
    .await;
    exec_ok(
        &srv,
        "INSERT INTO corr_r_col (id, grp, n, v) VALUES ('y1', 'g1', 999, 15), ('y2', 'g1', 999, 25)",
    )
    .await;

    for (sql, expected) in [
        (
            "SELECT id FROM corr_l WHERE n > ANY (SELECT v FROM corr_r WHERE corr_r.grp = corr_l.grp) ORDER BY id",
            vec!["x2"],
        ),
        (
            "SELECT id FROM corr_l WHERE n < SOME (SELECT v FROM corr_r WHERE corr_r.grp = corr_l.grp) ORDER BY id",
            vec!["x1", "x3"],
        ),
        (
            "SELECT id FROM corr_l WHERE n > ALL (SELECT v FROM corr_r WHERE corr_r.grp = corr_l.grp) ORDER BY id",
            vec!["x2", "x4", "x5"],
        ),
        (
            "SELECT id FROM corr_l WHERE n + 1 <= ALL (SELECT v FROM corr_r WHERE corr_r.grp = corr_l.grp) ORDER BY id",
            vec!["x1", "x4", "x5"],
        ),
        (
            "SELECT id FROM corr_l WHERE n <> ALL (SELECT v FROM corr_r WHERE corr_r.grp = corr_l.grp) ORDER BY id",
            vec!["x1", "x2", "x4", "x5"],
        ),
        (
            "SELECT id FROM corr_l WHERE n = ANY (SELECT v + 5 FROM corr_r WHERE corr_r.grp = corr_l.grp) ORDER BY id",
            vec!["x2"],
        ),
        (
            "SELECT id FROM corr_l WHERE NOT (n > ANY (SELECT v FROM corr_r WHERE corr_r.grp = corr_l.grp)) ORDER BY id",
            vec!["x1", "x4", "x5"],
        ),
        (
            "SELECT id FROM corr_l WHERE n > ALL (SELECT count(*) FROM corr_r WHERE corr_r.grp = corr_l.grp) ORDER BY id",
            vec!["x1", "x2", "x3", "x5"],
        ),
        (
            "SELECT id FROM corr_l_open WHERE n + 0 < ALL (SELECT v FROM corr_r_col WHERE corr_r_col.grp = corr_l_open.grp) ORDER BY id",
            vec!["x1", "x4"],
        ),
    ] {
        assert_eq!(text_ids(&srv, sql).await, expected, "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quantified_subquery_update_and_delete_all_engines() {
    let srv = TestServer::start().await;

    for ddl in [
        "CREATE COLLECTION ref_num (id TEXT PRIMARY KEY, grp TEXT, score INT) WITH (engine='document_strict')",
        "CREATE COLLECTION u_strict (id TEXT PRIMARY KEY, grp TEXT, n INT) WITH (engine='document_strict')",
        "CREATE COLLECTION u_open",
        "CREATE COLLECTION u_col (id TEXT PRIMARY KEY, grp TEXT, n INT) WITH (engine='columnar')",
        "CREATE COLLECTION u_kv (key TEXT PRIMARY KEY, grp TEXT, n INT) WITH (engine='kv')",
    ] {
        exec_ok(&srv, ddl).await;
    }

    exec_ok(
        &srv,
        "INSERT INTO ref_num (id, grp, score) VALUES ('r1', 'g1', 15), ('r2', 'g1', 25), ('r3', 'g2', 5)",
    )
    .await;

    for (tbl, key) in [
        ("u_strict", "id"),
        ("u_open", "id"),
        ("u_col", "id"),
        ("u_kv", "key"),
    ] {
        exec_ok(
            &srv,
            &format!(
                "INSERT INTO {tbl} ({key}, grp, n) VALUES \
                 ('a', 'g1', 10), ('b', 'g1', 20), ('c', 'g1', 30), ('d', 'g2', 40)"
            ),
        )
        .await;

        assert_eq!(
            affected(
                &srv,
                &format!("UPDATE {tbl} SET n = 100 WHERE n > ALL (SELECT score FROM ref_num)")
            )
            .await,
            2,
            "{tbl} > ALL update"
        );
        assert_eq!(
            affected(
                &srv,
                &format!(
                    "UPDATE {tbl} SET n = 200 WHERE n + 0 = SOME (SELECT score - 5 FROM ref_num WHERE id = 'r1')"
                )
            )
            .await,
            1,
            "{tbl} = SOME update"
        );
        assert_eq!(
            affected(
                &srv,
                &format!(
                    "UPDATE {tbl} SET n = 300 WHERE n > ANY (SELECT score FROM ref_num WHERE ref_num.grp = {tbl}.grp) AND n < 100"
                )
            )
            .await,
            1,
            "{tbl} correlated > ANY update"
        );
        assert_eq!(
            pair_rows(&srv, &format!("SELECT {key}, n FROM {tbl} ORDER BY {key}")).await,
            vec![
                ("a".into(), "200".into()),
                ("b".into(), "300".into()),
                ("c".into(), "100".into()),
                ("d".into(), "100".into()),
            ],
            "{tbl} after updates"
        );

        assert_eq!(
            affected(
                &srv,
                &format!("DELETE FROM {tbl} WHERE n <= ALL (SELECT score + 200 FROM ref_num)")
            )
            .await,
            3,
            "{tbl} <= ALL delete"
        );
        assert_eq!(
            text_ids(&srv, &format!("SELECT {key} FROM {tbl} ORDER BY {key}")).await,
            vec!["b"],
            "{tbl} after delete"
        );
    }
}
