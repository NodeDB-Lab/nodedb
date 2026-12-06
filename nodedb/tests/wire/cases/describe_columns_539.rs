// SPDX-License-Identifier: BUSL-1.1

//! Regression coverage for `DESCRIBE <collection>` column presence and
//! primary-key flags across all engines (issue #539).
//!
//! `DESCRIBE` must list an `id` row only when the collection actually has an
//! `id` column (declared, or synthesized for schemaless documents / keyless
//! columnar & spatial collections), and set `primary_key = t` strictly on
//! the real primary-key column(s) rather than blindly flagging `name == "id"`.

use crate::harness::TestServer;

async fn exec_ok(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("query failed: {e}\nsql: {sql}"));
}

async fn text_col(server: &TestServer, sql: &str) -> Vec<String> {
    server
        .query_text(sql)
        .await
        .unwrap_or_else(|e| panic!("query failed: {e}\nsql: {sql}"))
}

async fn assert_describe(server: &TestServer, name: &str, expected: &[(&str, &str, &str, &str)]) {
    let actual: Vec<(String, String, String, String)> = server
        .query_rows(&format!("DESCRIBE {name}"))
        .await
        .unwrap_or_else(|e| panic!("DESCRIBE {name}: {e}"))
        .into_iter()
        .map(|c| {
            assert_eq!(c.len(), 4, "DESCRIBE {name} row width: {c:?}");
            (c[0].clone(), c[1].clone(), c[2].clone(), c[3].clone())
        })
        .collect();
    let expected: Vec<(String, String, String, String)> = expected
        .iter()
        .map(|(f, t, n, pk)| (f.to_string(), t.to_string(), n.to_string(), pk.to_string()))
        .collect();
    assert_eq!(actual, expected, "DESCRIBE {name}");
}

async fn create_and_describe(
    server: &TestServer,
    ddl: &str,
    name: &str,
    expected: &[(&str, &str, &str, &str)],
) {
    exec_ok(server, ddl).await;
    assert_describe(server, name, expected).await;
}

async fn expect_unknown_id(server: &TestServer, sql: &str) {
    server
        .expect_error(sql, "column \"id\" does not exist")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_describe_and_catalog_match() {
    let server = TestServer::start().await;

    create_and_describe(
        &server,
        "CREATE COLLECTION kvp (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')",
        "kvp",
        &[
            ("key", "TEXT PRIMARY KEY", "false", "t"),
            ("value", "TEXT", "true", "f"),
            ("__storage", "kv", "false", "f"),
            ("__kv_key", "key (TEXT)", "false", "f"),
        ],
    )
    .await;
    expect_unknown_id(&server, "SELECT id FROM kvp").await;
    expect_unknown_id(
        &server,
        "INSERT INTO kvp (id, key, value) VALUES (NULL, 'a', 'b')",
    )
    .await;
    let pg_attrs = text_col(
        &server,
        "SELECT a.attname FROM pg_attribute a \
         WHERE a.attrelid = 'kvp'::regclass AND a.attnum > 0 AND NOT a.attisdropped \
         ORDER BY a.attnum",
    )
    .await;
    let info_cols = text_col(
        &server,
        "SELECT column_name FROM information_schema.columns \
         WHERE table_name = 'kvp' ORDER BY ordinal_position",
    )
    .await;
    assert_eq!(pg_attrs, vec!["key", "value"]);
    assert_eq!(info_cols, vec!["key", "value"]);

    create_and_describe(
        &server,
        "CREATE COLLECTION kvi (id TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')",
        "kvi",
        &[
            ("id", "TEXT PRIMARY KEY", "false", "t"),
            ("value", "TEXT", "true", "f"),
            ("__storage", "kv", "false", "f"),
            ("__kv_key", "id (TEXT)", "false", "f"),
        ],
    )
    .await;

    create_and_describe(
        &server,
        "CREATE COLLECTION kvid (k TEXT PRIMARY KEY, id TEXT, value TEXT) WITH (engine='kv')",
        "kvid",
        &[
            ("k", "TEXT PRIMARY KEY", "false", "t"),
            ("id", "TEXT", "true", "f"),
            ("value", "TEXT", "true", "f"),
            ("__storage", "kv", "false", "f"),
            ("__kv_key", "k (TEXT)", "false", "f"),
        ],
    )
    .await;
    exec_ok(
        &server,
        "INSERT INTO kvid (k, id, value) VALUES ('k1', 'real-id', 'v1')",
    )
    .await;
    assert_eq!(
        text_col(&server, "SELECT id FROM kvid").await,
        vec!["real-id"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timeseries_describe_omits_phantom_id() {
    let server = TestServer::start().await;

    create_and_describe(
        &server,
        "CREATE COLLECTION ts (timestamp TIMESTAMP TIME_KEY, host TEXT, cpu FLOAT) \
         WITH (engine='timeseries')",
        "ts",
        &[
            ("timestamp", "TIMESTAMP TIME_KEY", "true", "f"),
            ("host", "TEXT", "true", "f"),
            ("cpu", "FLOAT", "true", "f"),
            ("__storage", "timeseries", "false", "f"),
            ("__collection_type", "timeseries", "false", "f"),
        ],
    )
    .await;
    expect_unknown_id(&server, "SELECT id FROM ts").await;
    expect_unknown_id(
        &server,
        "INSERT INTO ts (id, timestamp, host, cpu) VALUES ('i', '2026-12-01 00:00:00', 'h', 1.0)",
    )
    .await;

    create_and_describe(
        &server,
        "CREATE COLLECTION ts_id (timestamp TIMESTAMP TIME_KEY, id TEXT, cpu FLOAT) \
         WITH (engine='timeseries')",
        "ts_id",
        &[
            ("timestamp", "TIMESTAMP TIME_KEY", "true", "f"),
            ("id", "TEXT", "true", "f"),
            ("cpu", "FLOAT", "true", "f"),
            ("__storage", "timeseries", "false", "f"),
            ("__collection_type", "timeseries", "false", "f"),
        ],
    )
    .await;
    exec_ok(
        &server,
        "INSERT INTO ts_id (timestamp, id, cpu) VALUES ('2026-12-01 00:00:00', 'real-id', 1.5)",
    )
    .await;
    assert_eq!(
        text_col(&server, "SELECT id FROM ts_id").await,
        vec!["real-id"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn document_strict_describe_handles_alt_pk_keyless_real_id_and_id_pk() {
    let server = TestServer::start().await;

    create_and_describe(
        &server,
        "CREATE COLLECTION sk (code TEXT PRIMARY KEY, v INT) WITH (engine='document_strict')",
        "sk",
        &[
            ("code", "TEXT PRIMARY KEY", "false", "t"),
            ("v", "INT", "true", "f"),
            ("__storage", "document_strict", "false", "f"),
        ],
    )
    .await;
    expect_unknown_id(&server, "SELECT id FROM sk").await;
    expect_unknown_id(&server, "INSERT INTO sk (id, code, v) VALUES ('x', 'c', 1)").await;

    create_and_describe(
        &server,
        "CREATE COLLECTION sn (a INT, b TEXT) WITH (engine='document_strict')",
        "sn",
        &[
            ("a", "INT", "true", "f"),
            ("b", "TEXT", "true", "f"),
            ("__storage", "document_strict", "false", "f"),
        ],
    )
    .await;
    expect_unknown_id(&server, "SELECT id FROM sn").await;

    create_and_describe(
        &server,
        "CREATE COLLECTION sid (code TEXT PRIMARY KEY, id TEXT, v INT) \
         WITH (engine='document_strict')",
        "sid",
        &[
            ("code", "TEXT PRIMARY KEY", "false", "t"),
            ("id", "TEXT", "true", "f"),
            ("v", "INT", "true", "f"),
            ("__storage", "document_strict", "false", "f"),
        ],
    )
    .await;
    exec_ok(
        &server,
        "INSERT INTO sid (code, id, v) VALUES ('c1', 'non-key-id', 7)",
    )
    .await;
    assert_eq!(
        text_col(&server, "SELECT id FROM sid").await,
        vec!["non-key-id"]
    );

    create_and_describe(
        &server,
        "CREATE COLLECTION si (id TEXT PRIMARY KEY, v INT) WITH (engine='document_strict')",
        "si",
        &[
            ("id", "TEXT PRIMARY KEY", "false", "t"),
            ("v", "INT", "true", "f"),
            ("__storage", "document_strict", "false", "f"),
        ],
    )
    .await;
    exec_ok(&server, "INSERT INTO si (id, v) VALUES ('pk-1', 9)").await;
    assert_eq!(text_col(&server, "SELECT id FROM si").await, vec!["pk-1"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_describe_matches_declared_and_keyless_keys() {
    let server = TestServer::start().await;

    create_and_describe(
        &server,
        "CREATE COLLECTION ck (code TEXT PRIMARY KEY, v INT) WITH (engine='columnar')",
        "ck",
        &[
            ("code", "TEXT PRIMARY KEY", "false", "t"),
            ("v", "INT", "true", "f"),
            ("__storage", "columnar", "false", "f"),
        ],
    )
    .await;
    expect_unknown_id(&server, "SELECT id FROM ck").await;
    expect_unknown_id(&server, "INSERT INTO ck (id, code, v) VALUES ('i', 'c', 1)").await;
    exec_ok(&server, "INSERT INTO ck (code, v) VALUES ('x', 1)").await;
    server
        .expect_error("INSERT INTO ck (code, v) VALUES ('x', 5)", "23505")
        .await;
    let ck_attrs = text_col(
        &server,
        "SELECT a.attname FROM pg_attribute a \
         WHERE a.attrelid = 'ck'::regclass AND a.attnum > 0 ORDER BY a.attnum",
    )
    .await;
    assert_eq!(ck_attrs, vec!["code", "v"]);
    let ck_con = server
        .query_rows(
            "SELECT conname, contype, conkey FROM pg_constraint \
             WHERE conrelid = 'ck'::regclass AND contype = 'p'",
        )
        .await
        .expect("pg_constraint ck");
    assert_eq!(ck_con, vec![vec!["ck_pkey", "p", "{1}"]]);
    assert_eq!(
        text_col(&server, "SELECT v FROM ck WHERE code = 'x'").await,
        vec!["1"]
    );

    create_and_describe(
        &server,
        "CREATE COLLECTION cid (code TEXT PRIMARY KEY, id TEXT, v INT) WITH (engine='columnar')",
        "cid",
        &[
            ("code", "TEXT PRIMARY KEY", "false", "t"),
            ("id", "TEXT", "true", "f"),
            ("v", "INT", "true", "f"),
            ("__storage", "columnar", "false", "f"),
        ],
    )
    .await;
    exec_ok(
        &server,
        "INSERT INTO cid (code, id, v) VALUES ('c1', 'dup', 10), ('c2', 'dup', 20)",
    )
    .await;
    assert_eq!(
        text_col(&server, "SELECT v FROM cid WHERE id = 'dup' ORDER BY v").await,
        vec!["10", "20"]
    );

    exec_ok(
        &server,
        "CREATE COLLECTION kc (a INT, b TEXT) WITH (engine='columnar')",
    )
    .await;
    exec_ok(&server, "INSERT INTO kc (a, b) VALUES (1, 'x')").await;
    assert_describe(
        &server,
        "kc",
        &[
            ("id", "TEXT", "false", "t"),
            ("a", "INT", "true", "f"),
            ("b", "TEXT", "true", "f"),
            ("__storage", "columnar", "false", "f"),
        ],
    )
    .await;
    let kc_rows = server
        .query_rows("SELECT id, a FROM kc")
        .await
        .expect("select id");
    assert_eq!(kc_rows.len(), 1);
    assert!(!kc_rows[0][0].is_empty(), "generated id must be non-empty");
    assert_eq!(kc_rows[0][1], "1");

    create_and_describe(
        &server,
        "CREATE COLLECTION comp (region TEXT PRIMARY KEY, id INT PRIMARY KEY, x INT) \
         WITH (engine='columnar')",
        "comp",
        &[
            ("region", "TEXT PRIMARY KEY", "false", "t"),
            ("id", "INT PRIMARY KEY", "false", "t"),
            ("x", "INT", "true", "f"),
            ("__storage", "columnar", "false", "f"),
        ],
    )
    .await;
    exec_ok(
        &server,
        "INSERT INTO comp (region, id, x) VALUES ('eu', 1, 10), ('us', 1, 20)",
    )
    .await;
    assert_eq!(
        text_col(&server, "SELECT x FROM comp WHERE id = 1 ORDER BY x").await,
        vec!["10", "20"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spatial_describe_matches_declared_and_keyless_keys() {
    let server = TestServer::start().await;

    create_and_describe(
        &server,
        "CREATE COLLECTION sp (code TEXT PRIMARY KEY, geom GEOMETRY SPATIAL_INDEX, name VARCHAR) \
         WITH (engine='spatial')",
        "sp",
        &[
            ("code", "TEXT PRIMARY KEY", "false", "t"),
            ("geom", "GEOMETRY SPATIAL_INDEX", "true", "f"),
            ("name", "VARCHAR", "true", "f"),
            ("__storage", "spatial", "false", "f"),
        ],
    )
    .await;
    expect_unknown_id(&server, "SELECT id FROM sp").await;
    expect_unknown_id(
        &server,
        "INSERT INTO sp (id, code, geom, name) VALUES ('i', 'y', ST_Point(1.0, 2.0), 'p')",
    )
    .await;
    exec_ok(
        &server,
        "INSERT INTO sp (code, geom, name) VALUES ('x', ST_Point(1.0, 2.0), 'p')",
    )
    .await;
    server
        .expect_error(
            "INSERT INTO sp (code, geom, name) VALUES ('x', ST_Point(3.0, 4.0), 'q')",
            "23505",
        )
        .await;
    let sp_con = server
        .query_rows(
            "SELECT conname, contype, conkey FROM pg_constraint \
             WHERE conrelid = 'sp'::regclass AND contype = 'p'",
        )
        .await
        .expect("pg_constraint sp");
    assert_eq!(sp_con, vec![vec!["sp_pkey", "p", "{1}"]]);
    assert_eq!(
        text_col(&server, "SELECT name FROM sp WHERE code = 'x'").await,
        vec!["p"]
    );

    create_and_describe(
        &server,
        "CREATE COLLECTION spid (code TEXT PRIMARY KEY, id TEXT, geom GEOMETRY SPATIAL_INDEX) \
         WITH (engine='spatial')",
        "spid",
        &[
            ("code", "TEXT PRIMARY KEY", "false", "t"),
            ("id", "TEXT", "true", "f"),
            ("geom", "GEOMETRY SPATIAL_INDEX", "true", "f"),
            ("__storage", "spatial", "false", "f"),
        ],
    )
    .await;

    exec_ok(
        &server,
        "CREATE COLLECTION ks (geom GEOMETRY SPATIAL_INDEX, name VARCHAR) WITH (engine='spatial')",
    )
    .await;
    exec_ok(
        &server,
        "INSERT INTO ks (geom, name) VALUES (ST_Point(1.0, 2.0), 'p')",
    )
    .await;
    assert_describe(
        &server,
        "ks",
        &[
            ("id", "TEXT", "false", "t"),
            ("geom", "GEOMETRY SPATIAL_INDEX", "true", "f"),
            ("name", "VARCHAR", "true", "f"),
            ("__storage", "spatial", "false", "f"),
        ],
    )
    .await;
    let ks_rows = server
        .query_rows("SELECT id, name FROM ks")
        .await
        .expect("select id");
    assert_eq!(ks_rows.len(), 1);
    assert!(!ks_rows[0][0].is_empty(), "generated id must be non-empty");
    assert_eq!(ks_rows[0][1], "p");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schemaless_and_vector_primary_describe_keys() {
    let server = TestServer::start().await;

    type DescribeRow<'a> = (&'a str, &'a str, &'a str, &'a str);
    let cases: &[(&str, &str, &[DescribeRow<'_>])] = &[
        (
            "CREATE COLLECTION sl_bare",
            "sl_bare",
            &[
                ("id", "TEXT", "false", "t"),
                ("document", "JSON", "true", "f"),
                ("__storage", "document_schemaless", "false", "f"),
            ],
        ),
        (
            "CREATE COLLECTION sl_alt (sku TEXT PRIMARY KEY, name TEXT) \
             WITH (engine='document_schemaless')",
            "sl_alt",
            &[
                ("sku", "TEXT PRIMARY KEY", "false", "t"),
                ("name", "TEXT", "true", "f"),
                ("__storage", "document_schemaless", "false", "f"),
            ],
        ),
        (
            "CREATE COLLECTION vp_id (id STRING PRIMARY KEY, vec VECTOR(3)) \
             WITH (engine='vector', primary='vector', vector_field='vec', dim=3)",
            "vp_id",
            &[
                ("id", "STRING PRIMARY KEY", "false", "t"),
                ("vec", "VECTOR(3)", "true", "f"),
                ("__storage", "vector", "false", "f"),
            ],
        ),
        (
            "CREATE COLLECTION vp_alt (sku STRING PRIMARY KEY, vec VECTOR(3)) \
             WITH (engine='vector', primary='vector', vector_field='vec', dim=3)",
            "vp_alt",
            &[
                ("sku", "STRING PRIMARY KEY", "false", "t"),
                ("vec", "VECTOR(3)", "true", "f"),
                ("__storage", "vector", "false", "f"),
            ],
        ),
    ];
    for (ddl, name, expected) in cases {
        create_and_describe(&server, ddl, name, expected).await;
    }
}
