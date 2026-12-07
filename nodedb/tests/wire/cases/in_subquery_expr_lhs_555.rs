// SPDX-License-Identifier: BUSL-1.1

//! Wire regression coverage for issue #555:
//! `IN (SELECT ...)` and `NOT IN (SELECT ...)` with parenthesized columns
//! (`(id)`, `("id")`, `((id))`, `(pz.id)`) or general scalar expressions
//! (`n + 0`, `lower(id)`, `n + 1`) across `SELECT`, `UPDATE`, and `DELETE`
//! on `document_strict`, `document_schemaless`, `columnar`, and `kv`, including
//! 3-valued NULL semantics and correlated subqueries.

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
async fn in_and_not_in_parenthesized_and_expr_lhs_select() {
    let srv = TestServer::start().await;

    for ddl in [
        "CREATE COLLECTION sub_ref (id TEXT PRIMARY KEY, tag TEXT, score INT) WITH (engine='document_strict')",
        "CREATE COLLECTION ds (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
        "CREATE COLLECTION ss",
        "CREATE COLLECTION cs (id TEXT PRIMARY KEY, n INT) WITH (engine='columnar')",
        "CREATE COLLECTION ks (key TEXT PRIMARY KEY, n INT) WITH (engine='kv')",
        "CREATE COLLECTION null_ref (id TEXT PRIMARY KEY, score INT) WITH (engine='document_strict')",
        "CREATE COLLECTION ds_null (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
    ] {
        exec_ok(&srv, ddl).await;
    }

    exec_ok(
        &srv,
        "INSERT INTO sub_ref (id, tag, score) VALUES ('a', 'g1', 10), ('B', 'g2', 20)",
    )
    .await;
    exec_ok(
        &srv,
        "INSERT INTO null_ref (id, score) VALUES ('p1', 10), ('p2', NULL)",
    )
    .await;
    exec_ok(
        &srv,
        "INSERT INTO ds_null (id, n) VALUES ('r1', 10), ('r2', 30), ('r3', NULL)",
    )
    .await;

    for (tbl, key) in [("ds", "id"), ("ss", "id"), ("cs", "id"), ("ks", "key")] {
        exec_ok(
            &srv,
            &format!("INSERT INTO {tbl} ({key}, n) VALUES ('a', 10), ('b', 20), ('c', 30)"),
        )
        .await;

        // Parenthesized bare, quoted, nested, and qualified identifiers.
        for pred in [
            format!("({key}) IN (SELECT id FROM sub_ref)"),
            format!("(\"{key}\") IN (SELECT id FROM sub_ref)"),
            format!("(({key})) IN (SELECT id FROM sub_ref)"),
            format!("(pz.{key}) IN (SELECT id FROM sub_ref)"),
            format!("{key} || '' IN (SELECT id FROM sub_ref)"),
            "n + 0 IN (SELECT score FROM sub_ref WHERE id = 'a')".to_string(),
            "n + 10 IN (SELECT score + 10 FROM sub_ref WHERE id = 'a')".to_string(),
        ] {
            let sql = format!("SELECT pz.{key} FROM {tbl} AS pz WHERE {pred} ORDER BY pz.{key}");
            assert_eq!(text_ids(&srv, &sql).await, vec!["a"], "{tbl}: {pred}");
        }

        // General scalar LHS (case-folding picks both 'a' and 'b' via 'B').
        let lower_sql = format!(
            "SELECT {key} FROM {tbl} WHERE lower({key}) IN (SELECT lower(id) FROM sub_ref) ORDER BY {key}"
        );
        assert_eq!(
            text_ids(&srv, &lower_sql).await,
            vec!["a", "b"],
            "{tbl} lower IN"
        );

        // Parenthesized & expression NOT IN.
        for (pred, expected) in [
            (
                format!("({key}) NOT IN (SELECT id FROM sub_ref)"),
                vec!["b", "c"],
            ),
            (
                format!("lower({key}) NOT IN (SELECT lower(id) FROM sub_ref)"),
                vec!["c"],
            ),
            (
                "n + 0 NOT IN (SELECT score FROM sub_ref)".to_string(),
                vec!["c"],
            ),
        ] {
            let sql = format!("SELECT {key} FROM {tbl} WHERE {pred} ORDER BY {key}");
            assert_eq!(text_ids(&srv, &sql).await, expected, "{tbl}: {pred}");
        }
    }

    // 3-valued logic for expression LHS NOT IN:
    // 1) Any NULL inside subquery makes non-empty NOT IN yield zero rows.
    assert!(
        text_ids(
            &srv,
            "SELECT id FROM ds_null WHERE n + 0 NOT IN (SELECT score FROM null_ref) ORDER BY id"
        )
        .await
        .is_empty()
    );
    // 2) NULL LHS row excluded against non-empty subquery without NULLs, included against empty.
    assert_eq!(
        text_ids(
            &srv,
            "SELECT id FROM ds_null WHERE n + 0 NOT IN (SELECT score FROM sub_ref) ORDER BY id"
        )
        .await,
        vec!["r2"]
    );
    assert_eq!(
        text_ids(
            &srv,
            "SELECT id FROM ds_null WHERE n + 0 NOT IN (SELECT score FROM sub_ref WHERE score > 999) ORDER BY id"
        )
        .await,
        vec!["r1", "r2", "r3"]
    );

    // Correlated expression LHS IN and NOT IN.
    exec_ok(
        &srv,
        "CREATE COLLECTION corr_l (id TEXT PRIMARY KEY, grp TEXT, n INT) WITH (engine='document_strict')",
    )
    .await;
    exec_ok(
        &srv,
        "CREATE COLLECTION corr_r (id TEXT PRIMARY KEY, grp TEXT, v INT) WITH (engine='document_strict')",
    )
    .await;
    exec_ok(
        &srv,
        "INSERT INTO corr_l (id, grp, n) VALUES ('x1', 'g1', 10), ('x2', 'g1', 99), ('x3', 'g2', NULL)",
    )
    .await;
    exec_ok(
        &srv,
        "INSERT INTO corr_r (id, grp, v) VALUES ('y1', 'g1', 11), ('y2', 'g2', 50)",
    )
    .await;
    assert_eq!(
        text_ids(
            &srv,
            "SELECT id FROM corr_l WHERE n + 1 IN (SELECT v FROM corr_r WHERE corr_r.grp = corr_l.grp) ORDER BY id"
        )
        .await,
        vec!["x1"]
    );
    assert_eq!(
        text_ids(
            &srv,
            "SELECT id FROM corr_l WHERE n + 1 NOT IN (SELECT v FROM corr_r WHERE corr_r.grp = corr_l.grp) ORDER BY id"
        )
        .await,
        vec!["x2"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_and_not_in_parenthesized_and_expr_lhs_update_delete() {
    let srv = TestServer::start().await;

    for ddl in [
        "CREATE COLLECTION ref_ids (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
        "CREATE COLLECTION u_strict (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
        "CREATE COLLECTION u_open",
        "CREATE COLLECTION u_col (id TEXT PRIMARY KEY, n INT) WITH (engine='columnar')",
        "CREATE COLLECTION u_kv (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')",
    ] {
        exec_ok(&srv, ddl).await;
    }
    exec_ok(
        &srv,
        "INSERT INTO ref_ids (id, n) VALUES ('a', 1), ('B', 2)",
    )
    .await;

    // Document strict, schemaless, and columnar UPDATE & DELETE.
    for tbl in ["u_strict", "u_open", "u_col"] {
        exec_ok(
            &srv,
            &format!("INSERT INTO {tbl} (id, n) VALUES ('a', 1), ('b', 2), ('c', 3), ('d', 4)"),
        )
        .await;

        assert_eq!(
            affected(
                &srv,
                &format!("UPDATE {tbl} SET n = 10 WHERE (id) IN (SELECT id FROM ref_ids)")
            )
            .await,
            1,
            "{tbl} (id) IN"
        );
        assert_eq!(
            affected(
                &srv,
                &format!(
                    "UPDATE {tbl} AS pz SET n = 20 WHERE ((pz.id)) IN (SELECT lower(id) FROM ref_ids) AND n = 2"
                )
            )
            .await,
            1,
            "{tbl} ((pz.id)) IN"
        );
        assert_eq!(
            affected(
                &srv,
                &format!("UPDATE {tbl} SET n = 30 WHERE n + 0 IN (SELECT n + 1 FROM ref_ids WHERE id = 'B')")
            )
            .await,
            1,
            "{tbl} n + 0 IN"
        );
        assert_eq!(
            pair_rows(&srv, &format!("SELECT id, n FROM {tbl} ORDER BY id")).await,
            vec![
                ("a".into(), "10".into()),
                ("b".into(), "20".into()),
                ("c".into(), "30".into()),
                ("d".into(), "4".into()),
            ],
            "{tbl} after updates"
        );

        assert_eq!(
            affected(
                &srv,
                &format!("DELETE FROM {tbl} WHERE lower(id) IN (SELECT lower(id) FROM ref_ids)")
            )
            .await,
            2,
            "{tbl} lower(id) IN delete"
        );
        assert_eq!(
            affected(
                &srv,
                &format!("DELETE FROM {tbl} WHERE n + 0 NOT IN (SELECT 4)")
            )
            .await,
            1,
            "{tbl} n + 0 NOT IN delete"
        );
        assert_eq!(
            text_ids(&srv, &format!("SELECT id FROM {tbl} ORDER BY id")).await,
            vec!["d"],
            "{tbl} remaining"
        );
    }

    // KV engine UPDATE & DELETE with parenthesized and expression LHS.
    exec_ok(
        &srv,
        "INSERT INTO u_kv (key, value) VALUES ('a', '1'), ('b', '2'), ('c', '3')",
    )
    .await;
    assert_eq!(
        affected(
            &srv,
            "UPDATE u_kv SET value = 'updated' WHERE lower(key) IN (SELECT lower(id) FROM ref_ids)"
        )
        .await,
        2
    );
    assert_eq!(
        pair_rows(&srv, "SELECT key, value FROM u_kv ORDER BY key").await,
        vec![
            ("a".into(), "updated".into()),
            ("b".into(), "updated".into()),
            ("c".into(), "3".into()),
        ]
    );
    assert_eq!(
        affected(
            &srv,
            "DELETE FROM u_kv WHERE (key) NOT IN (SELECT lower(id) FROM ref_ids)"
        )
        .await,
        1
    );
    assert_eq!(
        text_ids(&srv, "SELECT key FROM u_kv ORDER BY key").await,
        vec!["a", "b"]
    );
}
