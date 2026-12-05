// SPDX-License-Identifier: BUSL-1.1

//! End-to-end SQL 3VL (`Truth` & `Edge::admits`) wire suite for issue #515,
//! including #501 indexed/CRDT NULL regressions and #480 graph MATCH 3VL.

use tokio_postgres::SimpleQueryMessage;

use crate::harness::TestServer;

async fn exec_all(srv: &TestServer, stmts: &[&str]) {
    for sql in stmts {
        srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

async fn sorted_keys(srv: &TestServer, sql: &str) -> Vec<String> {
    let mut keys: Vec<String> = srv
        .query_text(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    keys.sort();
    keys
}

/// Read the first column of a single-row simple query, preserving SQL `NULL`
/// (`None`) vs normalized text (`"true"` / `"false"` for boolean cells).
async fn single_cell(srv: &TestServer, sql: &str) -> Option<String> {
    let msgs = srv
        .client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    for msg in msgs {
        if let SimpleQueryMessage::Row(row) = msg {
            return row.get(0).map(|s| match s {
                "t" => "true".to_string(),
                "f" => "false".to_string(),
                other => other.to_string(),
            });
        }
    }
    panic!("{sql}: expected one row");
}

const THREE_VL_CASES: &[(&str, &[&str])] = &[
    ("a = NULL", &[]),
    ("a != NULL", &[]),
    ("NOT (a = NULL)", &[]),
    ("NOT (a = NULL AND b = 1)", &["n_b2", "m_b2"]),
    ("NOT (a = NULL OR b = 1)", &[]),
    ("w IN (1, NULL)", &["one"]),
    ("NOT (w IN (1, NULL))", &[]),
    ("w NOT IN (1, NULL)", &[]),
];

async fn verify_where_matrix(srv: &TestServer, table: &str, omit_n_b2: bool) {
    for (pred, want) in THREE_VL_CASES {
        let mut expected: Vec<String> = want
            .iter()
            .filter(|k| !omit_n_b2 || **k != "n_b2")
            .map(|k| (*k).to_string())
            .collect();
        expected.sort();
        let sql = format!("SELECT id FROM {table} WHERE {pred}");
        assert_eq!(sorted_keys(srv, &sql).await, expected, "{table}: {sql}");
    }
}

async fn seed_typed_rows(srv: &TestServer, table: &str, engine_opt: &str, float_cols: bool) {
    let col_type = if float_cols { "FLOAT" } else { "INT" };
    let schema = if engine_opt == "engine='timeseries'" {
        format!(
            "CREATE COLLECTION {table} (ts BIGINT TIME_KEY, id TEXT, a {col_type}, b {col_type}, \
             w {col_type}) WITH ({engine_opt})"
        )
    } else {
        format!(
            "CREATE COLLECTION {table} (id TEXT PRIMARY KEY, a {col_type}, b {col_type}, \
             w {col_type}) WITH ({engine_opt})"
        )
    };
    srv.exec(&schema).await.unwrap();
    let insert = if engine_opt == "engine='timeseries'" {
        format!(
            "INSERT INTO {table} (ts, id, a, b, w) VALUES \
             (1000, 'one', 1, 1, 1), \
             (2000, 'n_b1', NULL, 1, 5), \
             (3000, 'n_b2', NULL, 2, NULL)"
        )
    } else {
        format!(
            "INSERT INTO {table} (id, a, b, w) VALUES \
             ('one', 1, 1, 1), \
             ('n_b1', NULL, 1, 5), \
             ('n_b2', NULL, 2, NULL)"
        )
    };
    srv.exec(&insert).await.unwrap();
    if engine_opt == "engine='timeseries'" {
        srv.exec(&format!(
            "INSERT INTO {table} (ts, id, b) VALUES (4000, 'm_b2', 2)"
        ))
        .await
        .unwrap();
    } else {
        srv.exec(&format!("INSERT INTO {table} (id, b) VALUES ('m_b2', 2)"))
            .await
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn where_kleene_3vl_across_all_row_engines() {
    let srv = TestServer::start().await;
    for (table, opts, float_cols) in [
        ("t_strict", "engine='document_strict'", false),
        ("t_schemaless", "engine='document_schemaless'", false),
        ("t_columnar", "engine='columnar'", false),
        ("t_kv", "engine='kv'", false),
        ("t_ts", "engine='timeseries'", true),
    ] {
        seed_typed_rows(&srv, table, opts, float_cols).await;
        verify_where_matrix(&srv, table, false).await;
    }

    // Schemaless document with no declared schema columns still treats absent fields as NULL.
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION t_open WITH (engine='document_schemaless')",
            "INSERT INTO t_open { id: 'one', a: 1, b: 1, w: 1 }",
            "INSERT INTO t_open { id: 'n_b1', a: null, b: 1, w: 5 }",
            "INSERT INTO t_open { id: 'm_b2', b: 2 }",
        ],
    )
    .await;
    verify_where_matrix(&srv, "t_open", true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn indexed_eq_null_and_crdt_null_dml_never_match_empty_key() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION idx_null (id TEXT PRIMARY KEY, email TEXT) WITH (engine='document_strict')",
            "CREATE INDEX idx_null_email ON idx_null (email)",
            "INSERT INTO idx_null (id, email) VALUES ('', ''), ('e1', NULL), ('e2', 'a@b')",
        ],
    )
    .await;
    assert_eq!(
        sorted_keys(&srv, "SELECT id FROM idx_null WHERE email = NULL").await,
        Vec::<String>::new()
    );
    assert_eq!(
        sorted_keys(&srv, "SELECT id FROM idx_null WHERE id = NULL").await,
        Vec::<String>::new()
    );
    assert_eq!(
        sorted_keys(&srv, "SELECT id FROM idx_null WHERE email = ''").await,
        vec!["".to_string()]
    );

    // CRDT UPDATE/DELETE with NULL key never creates or mutates `document_id: ""`.
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION crdt_null (id TEXT PRIMARY KEY, title TEXT) WITH (crdt='true')",
            "INSERT INTO crdt_null (id, title) VALUES ('a', 't1'), ('b', 't2')",
            "UPDATE crdt_null SET title = 'ghost' WHERE id = NULL",
            "UPDATE crdt_null SET title = 'ok_a' WHERE id IN ('a', NULL)",
            "DELETE FROM crdt_null WHERE id = NULL",
            "DELETE FROM crdt_null WHERE id IN ('b', NULL)",
        ],
    )
    .await;
    let rows = srv
        .query_rows("SELECT id, title FROM crdt_null ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows, vec![vec!["a".to_string(), "ok_a".to_string()]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn check_and_transition_check_admit_unknown_via_check_edge() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION chk_3vl (id TEXT PRIMARY KEY, lo INT, hi INT, score INT) \
             WITH (engine='document_strict')",
            "ALTER COLLECTION chk_3vl ADD CONSTRAINT range_ok CHECK (NEW.lo <= NEW.hi)",
            "ALTER COLLECTION chk_3vl ADD TRANSITION CHECK non_dec (NEW.score >= OLD.score)",
            "INSERT INTO chk_3vl (id, lo, hi, score) VALUES ('r_null_lo', NULL, 10, 10)",
            "INSERT INTO chk_3vl (id, lo, hi, score) VALUES ('r_null_hi', 10, NULL, 10)",
            "UPDATE chk_3vl SET score = NULL WHERE id = 'r_null_lo'",
        ],
    )
    .await;
    srv.expect_error(
        "INSERT INTO chk_3vl (id, lo, hi, score) VALUES ('bad_rng', 20, 10, 10)",
        "range_ok",
    )
    .await;
    srv.expect_error(
        "UPDATE chk_3vl SET score = 5 WHERE id = 'r_null_hi'",
        "non_dec",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rls_policy_denies_unknown_via_policy_edge() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION rls_3vl (id TEXT PRIMARY KEY, owner TEXT, tier INT) \
             WITH (engine='document_strict')",
            "INSERT INTO rls_3vl (id, owner, tier) VALUES \
             ('null_t1', NULL, 1), ('null_t2', NULL, 2), ('bob_t1', 'bob', 1), ('bob_t2', 'bob', 2)",
            "CREATE RLS POLICY p_3vl ON rls_3vl FOR READ USING (NOT (owner = NULL AND tier = 1))",
            "CREATE COLLECTION rls_3vl_not (id TEXT PRIMARY KEY, owner TEXT) \
             WITH (engine='document_strict')",
            "INSERT INTO rls_3vl_not (id, owner) VALUES \
             ('null_r', NULL), ('bob_r', 'bob'), ('alice_r', 'alice')",
            "CREATE RLS POLICY p_not_bob ON rls_3vl_not FOR READ USING (NOT (owner = 'bob'))",
            "CREATE COLLECTION rls_w_3vl (id TEXT PRIMARY KEY, tier INT) \
             WITH (engine='document_strict')",
            "CREATE RLS POLICY p_w_3vl ON rls_w_3vl FOR WRITE USING (tier > 0)",
            "CREATE USER reader_3vl WITH PASSWORD 'pw_3vl' ROLE readwrite",
        ],
    )
    .await;
    let (client, handle) = srv.connect_as("reader_3vl", "pw_3vl").await.unwrap();
    let collect_ids = |msgs: Vec<SimpleQueryMessage>| -> Vec<String> {
        msgs.into_iter()
            .filter_map(|m| match m {
                SimpleQueryMessage::Row(r) => r.get(0).map(str::to_string),
                _ => None,
            })
            .collect()
    };
    let vis_cmp = collect_ids(
        client
            .simple_query("SELECT id FROM rls_3vl ORDER BY id")
            .await
            .unwrap(),
    );
    assert_eq!(vis_cmp, vec!["bob_t2".to_string(), "null_t2".to_string()]);

    let vis_not = collect_ids(
        client
            .simple_query("SELECT id FROM rls_3vl_not ORDER BY id")
            .await
            .unwrap(),
    );
    assert_eq!(vis_not, vec!["alice_r".to_string()]);

    let denied_write = client
        .simple_query("INSERT INTO rls_w_3vl (id, tier) VALUES ('w_null', NULL)")
        .await;
    assert!(denied_write.is_err(), "write RLS must deny UNKNOWN tier");
    client
        .simple_query("INSERT INTO rls_w_3vl (id, tier) VALUES ('w_ok', 1)")
        .await
        .unwrap();
    drop(client);
    handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partial_index_excludes_unknown_via_partial_index_edge() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION pidx_3vl (id TEXT PRIMARY KEY, email TEXT, status TEXT) \
             WITH (engine='document_strict')",
            "CREATE UNIQUE INDEX uq_pidx_active ON pidx_3vl (email) WHERE status = 'active'",
            "INSERT INTO pidx_3vl (id, email, status) VALUES ('n1', 'dup@x', NULL)",
            "INSERT INTO pidx_3vl (id, email, status) VALUES ('n2', 'dup@x', NULL)",
            "INSERT INTO pidx_3vl (id, email, status) VALUES ('a1', 'act@x', 'active')",
            "CREATE COLLECTION pidx_not_3vl (id TEXT PRIMARY KEY, email TEXT, status TEXT) \
             WITH (engine='document_strict')",
            "CREATE UNIQUE INDEX uq_pidx_not_del ON pidx_not_3vl (email) WHERE NOT (status = 'deleted')",
            "INSERT INTO pidx_not_3vl (id, email, status) VALUES ('u1', 'same@x', NULL)",
            "INSERT INTO pidx_not_3vl (id, email, status) VALUES ('u2', 'same@x', NULL)",
        ],
    )
    .await;
    srv.expect_error(
        "INSERT INTO pidx_3vl (id, email, status) VALUES ('a2', 'act@x', 'active')",
        "unique",
    )
    .await;
    assert_eq!(
        sorted_keys(
            &srv,
            "SELECT id FROM pidx_3vl WHERE email = 'dup@x' AND status = 'active'"
        )
        .await,
        Vec::<String>::new()
    );
    assert_eq!(
        sorted_keys(&srv, "SELECT id FROM pidx_3vl WHERE email = 'dup@x'").await,
        vec!["n1".to_string(), "n2".to_string()]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn trigger_when_does_not_fire_on_unknown() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION trg_3vl (id TEXT PRIMARY KEY, a INT, b INT) \
             WITH (engine='document_strict')",
            "CREATE TRIGGER trg_when_3vl BEFORE INSERT ON trg_3vl FOR EACH ROW \
             WHEN (NOT (NEW.a = NULL AND NEW.b = 1)) \
             BEGIN RAISE EXCEPTION 'when_fired'; END",
            "INSERT INTO trg_3vl (id, a, b) VALUES ('ok_unk', NULL, 1)",
        ],
    )
    .await;
    srv.expect_error(
        "INSERT INTO trg_3vl (id, a, b) VALUES ('hit_true', NULL, 2)",
        "when_fired",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scalar_expressions_case_and_select_obey_3vl() {
    let srv = TestServer::start().await;
    assert_eq!(single_cell(&srv, "SELECT (1 = NULL)").await, None);
    assert_eq!(
        single_cell(&srv, "SELECT (NULL AND FALSE)")
            .await
            .as_deref(),
        Some("false")
    );
    assert_eq!(
        single_cell(&srv, "SELECT (NULL OR TRUE)").await.as_deref(),
        Some("true")
    );
    assert_eq!(single_cell(&srv, "SELECT (NULL AND TRUE)").await, None);
    assert_eq!(single_cell(&srv, "SELECT (NULL OR FALSE)").await, None);
    assert_eq!(single_cell(&srv, "SELECT (NOT (1 = NULL))").await, None);
    assert_eq!(
        single_cell(
            &srv,
            "SELECT CASE NULL WHEN NULL THEN 'hit' ELSE 'miss' END"
        )
        .await
        .as_deref(),
        Some("miss")
    );
    assert_eq!(
        single_cell(
            &srv,
            "SELECT CASE WHEN (1 = NULL) THEN 'hit' ELSE 'miss' END"
        )
        .await
        .as_deref(),
        Some("miss")
    );
    assert_eq!(
        single_cell(&srv, "SELECT NULLIF(1, NULL)").await.as_deref(),
        Some("1")
    );
    assert_eq!(single_cell(&srv, "SELECT NULLIF(NULL, NULL)").await, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graph_match_where_obeys_kleene_3vl() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION gm_3vl (id TEXT PRIMARY KEY, w INT, x INT) \
             WITH (engine='document_strict')",
            "INSERT INTO gm_3vl (id, w, x) VALUES \
             ('n0', 0, 0), ('n_null_1', NULL, 1), ('n_null_2', NULL, 2), \
             ('n_one_1', 1, 1), ('n_five_2', 5, 2)",
            "GRAPH INSERT EDGE IN 'gm_3vl' FROM 'n0' TO 'n_null_1' TYPE 'L' \
             PROPERTIES '{\"w\": null, \"x\": 1}'",
            "GRAPH INSERT EDGE IN 'gm_3vl' FROM 'n0' TO 'n_null_2' TYPE 'L' \
             PROPERTIES '{\"w\": null, \"x\": 2}'",
            "GRAPH INSERT EDGE IN 'gm_3vl' FROM 'n0' TO 'n_one_1' TYPE 'L' \
             PROPERTIES '{\"w\": 1, \"x\": 1}'",
            "GRAPH INSERT EDGE IN 'gm_3vl' FROM 'n0' TO 'n_five_2' TYPE 'L' \
             PROPERTIES '{\"w\": 5, \"x\": 2}'",
            "GRAPH INSERT EDGE IN 'gm_3vl' FROM 'n0' TO 'n_missing' TYPE 'L'",
        ],
    )
    .await;

    assert_eq!(
        sorted_keys(
            &srv,
            "MATCH (a)-[r:L]->(b) IN 'gm_3vl' WHERE NOT (r.w = NULL AND r.x = 1) RETURN b"
        )
        .await,
        vec!["n_five_2".to_string(), "n_null_2".to_string()]
    );
    assert_eq!(
        sorted_keys(
            &srv,
            "MATCH (a)-[r:L]->(b) IN 'gm_3vl' WHERE NOT (r.w IN (1, NULL)) RETURN b"
        )
        .await,
        Vec::<String>::new()
    );
    assert_eq!(
        sorted_keys(
            &srv,
            "MATCH (a)-[r:L]->(b) IN 'gm_3vl' WHERE r.w IN (1, NULL) RETURN b"
        )
        .await,
        vec!["n_one_1".to_string()]
    );
    assert_eq!(
        sorted_keys(
            &srv,
            "MATCH (a)-[r:L]->(b) IN 'gm_3vl' WHERE NOT (b.w = NULL AND b.x = 1) RETURN b"
        )
        .await,
        vec!["n_five_2".to_string(), "n_null_2".to_string()]
    );
    assert_eq!(
        sorted_keys(
            &srv,
            "MATCH (a)-[r:L]->(b) IN 'gm_3vl' WHERE NOT (b.w IN (1, NULL)) RETURN b"
        )
        .await,
        Vec::<String>::new()
    );
}
