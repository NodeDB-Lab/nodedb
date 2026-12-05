// SPDX-License-Identifier: BUSL-1.1

//! Wire-protocol regression tests for issues #479 and #456.
//!
//! - #479: `SELECT *` and `RETURNING *` over pgwire must preserve each declared
//!   column's type OID (`INT4`, `BOOL`, `FLOAT8`, `TIMESTAMP`, `FLOAT4_ARRAY`,
//!   etc.) instead of flattening every column to `TEXT` (OID 25). Open
//!   schemaless relations preserve declared column OIDs and report `TEXT` for
//!   undeclared dynamic fields.
//! - #456: Strict `VECTOR(n)` columns report `FLOAT4_ARRAY` (OID 1021) and
//!   render `{0.1,0.2,0.3}` identically across `SELECT emb`, `SELECT id, emb`,
//!   `SELECT *`, and `RETURNING *`. Undeclared schemaless `ARRAY[0.1, 0.2, 0.3]`
//!   stores and renders numeric JSON `[0.1,0.2,0.3]` instead of stringified
//!   `["0.1","0.2","0.3"]`, without breaking `DECIMAL` precision.

use std::error::Error;

use tokio_postgres::types::{FromSql, Type};

use crate::harness::TestServer;
use crate::harness::raw_pgwire::RawPgConn;

struct Float4ArrayText(String);

impl<'a> FromSql<'a> for Float4ArrayText {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        Ok(Self(std::str::from_utf8(raw)?.to_owned()))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::FLOAT4_ARRAY
    }
}

struct RawResult {
    columns: Vec<(String, u32)>,
    rows: Vec<Vec<Option<String>>>,
}

fn read_cstr(body: &[u8], pos: &mut usize) -> String {
    let start = *pos;
    while body[*pos] != 0 {
        *pos += 1;
    }
    let s = String::from_utf8_lossy(&body[start..*pos]).into_owned();
    *pos += 1;
    s
}

fn read_i16(body: &[u8], pos: &mut usize) -> i16 {
    let v = i16::from_be_bytes([body[*pos], body[*pos + 1]]);
    *pos += 2;
    v
}

fn read_i32(body: &[u8], pos: &mut usize) -> i32 {
    let v = i32::from_be_bytes([body[*pos], body[*pos + 1], body[*pos + 2], body[*pos + 3]]);
    *pos += 4;
    v
}

async fn raw_simple_query(port: u16, sql: &str) -> RawResult {
    let mut conn = RawPgConn::connect(port, "nodedb", "default").await;
    let messages = conn.simple_query(sql).await;

    let mut columns = Vec::new();
    let mut rows = Vec::new();

    for (tag, body) in messages {
        match tag {
            b'T' => {
                let mut pos = 0usize;
                let n = read_i16(&body, &mut pos);
                for _ in 0..n {
                    let name = read_cstr(&body, &mut pos);
                    let _table_oid = read_i32(&body, &mut pos);
                    let _col = read_i16(&body, &mut pos);
                    let type_oid = read_i32(&body, &mut pos) as u32;
                    let _type_len = read_i16(&body, &mut pos);
                    let _type_mod = read_i32(&body, &mut pos);
                    let _format = read_i16(&body, &mut pos);
                    columns.push((name, type_oid));
                }
            }
            b'D' => {
                let mut pos = 0usize;
                let n = read_i16(&body, &mut pos);
                let mut row = Vec::with_capacity(n as usize);
                for _ in 0..n {
                    let flen = read_i32(&body, &mut pos);
                    if flen < 0 {
                        row.push(None);
                    } else {
                        let flen = flen as usize;
                        let s = String::from_utf8_lossy(&body[pos..pos + flen]).into_owned();
                        pos += flen;
                        row.push(Some(s));
                    }
                }
                rows.push(row);
            }
            _ => {}
        }
    }

    RawResult { columns, rows }
}

fn raw_cols(cols: &[(&str, Type)]) -> Vec<(String, u32)> {
    cols.iter()
        .map(|(n, t)| ((*n).to_string(), t.oid()))
        .collect()
}

fn raw_row(cells: &[&str]) -> Vec<Option<String>> {
    cells.iter().map(|v| Some((*v).to_string())).collect()
}

async fn assert_simple_and_extended_match(
    srv: &TestServer,
    star_sql: &str,
    explicit_sql: &str,
    expected_cols: &[(&str, Type)],
    expected_row: &[&str],
) {
    let expected_raw = raw_cols(expected_cols);
    let expected_cells = raw_row(expected_row);
    let expected_refs: Vec<(&str, u32)> =
        expected_cols.iter().map(|(n, t)| (*n, t.oid())).collect();

    for sql in [star_sql, explicit_sql] {
        let raw = raw_simple_query(srv.pg_port, sql).await;
        assert_eq!(raw.columns, expected_raw, "simple RowDescription for {sql}");
        assert_eq!(
            raw.rows,
            vec![expected_cells.clone()],
            "simple rows for {sql}"
        );

        let stmt = srv
            .client
            .prepare(sql)
            .await
            .unwrap_or_else(|e| panic!("prepare {sql}: {e}"));
        let described: Vec<(&str, u32)> = stmt
            .columns()
            .iter()
            .map(|c| (c.name(), c.type_().oid()))
            .collect();
        assert_eq!(described, expected_refs, "extended Describe for {sql}");

        let rows = srv
            .client
            .query(&stmt, &[])
            .await
            .unwrap_or_else(|e| panic!("execute {sql}: {e}"));
        assert_eq!(rows.len(), 1, "one row for {sql}");
        let exec_cols: Vec<(&str, u32)> = rows[0]
            .columns()
            .iter()
            .map(|c| (c.name(), c.type_().oid()))
            .collect();
        assert_eq!(
            exec_cols, expected_refs,
            "extended RowDescription for {sql}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn select_star_preserves_oids_across_closed_engines() {
    let srv = TestServer::start().await;

    // 1. document_strict (CREATE TABLE default)
    srv.exec("CREATE TABLE p2_strict (id SERIAL PRIMARY KEY, age INTEGER, active BOOLEAN)")
        .await
        .expect("create p2_strict");
    srv.exec("INSERT INTO p2_strict (age, active) VALUES (10, true)")
        .await
        .expect("insert p2_strict");
    assert_simple_and_extended_match(
        &srv,
        "SELECT * FROM p2_strict WHERE id = 1",
        "SELECT id, age, active FROM p2_strict WHERE id = 1",
        &[
            ("id", Type::INT4),
            ("age", Type::INT4),
            ("active", Type::BOOL),
        ],
        &["1", "10", "t"],
    )
    .await;

    // 2. columnar
    srv.exec(
        "CREATE COLLECTION p2_col (id TEXT PRIMARY KEY, count INT, ok BOOLEAN, score DOUBLE) \
         WITH (engine='columnar')",
    )
    .await
    .expect("create p2_col");
    srv.exec("INSERT INTO p2_col (id, count, ok, score) VALUES ('c1', 7, true, 2.5)")
        .await
        .expect("insert p2_col");
    assert_simple_and_extended_match(
        &srv,
        "SELECT * FROM p2_col WHERE id = 'c1'",
        "SELECT id, count, ok, score FROM p2_col WHERE id = 'c1'",
        &[
            ("id", Type::TEXT),
            ("count", Type::INT4),
            ("ok", Type::BOOL),
            ("score", Type::FLOAT8),
        ],
        &["c1", "7", "t", "2.5"],
    )
    .await;

    // 3. timeseries
    srv.exec(
        "CREATE COLLECTION p2_ts (ts TIMESTAMP TIME_KEY, host TEXT, v FLOAT, ok BOOLEAN) \
         WITH (engine='timeseries')",
    )
    .await
    .expect("create p2_ts");
    srv.exec(
        "INSERT INTO p2_ts (ts, host, v, ok) \
         VALUES ('2020-03-05 10:00:00', 'h1', 1.5, false)",
    )
    .await
    .expect("insert p2_ts");
    assert_simple_and_extended_match(
        &srv,
        "SELECT * FROM p2_ts",
        "SELECT ts, host, v, ok FROM p2_ts",
        &[
            ("ts", Type::TIMESTAMP),
            ("host", Type::TEXT),
            ("v", Type::FLOAT8),
            ("ok", Type::BOOL),
        ],
        &["2020-03-05T10:00:00.000000Z", "h1", "1.5", "f"],
    )
    .await;

    // 4. kv
    srv.exec(
        "CREATE COLLECTION p2_kv (k TEXT PRIMARY KEY, n INT, flag BOOLEAN) WITH (engine='kv')",
    )
    .await
    .expect("create p2_kv");
    srv.exec("INSERT INTO p2_kv (k, n, flag) VALUES ('k1', 42, true)")
        .await
        .expect("insert p2_kv");
    assert_simple_and_extended_match(
        &srv,
        "SELECT * FROM p2_kv WHERE k = 'k1'",
        "SELECT k, n, flag FROM p2_kv WHERE k = 'k1'",
        &[("k", Type::TEXT), ("n", Type::INT4), ("flag", Type::BOOL)],
        &["k1", "42", "t"],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn returning_star_preserves_oids_on_closed_and_open_collections() {
    let srv = TestServer::start().await;

    srv.exec("CREATE TABLE ret_p2 (id SERIAL PRIMARY KEY, age INTEGER, active BOOLEAN)")
        .await
        .expect("create ret_p2");

    let simple_ins = raw_simple_query(
        srv.pg_port,
        "INSERT INTO ret_p2 (age, active) VALUES (10, true) RETURNING *",
    )
    .await;
    assert_eq!(
        simple_ins.columns,
        raw_cols(&[
            ("id", Type::INT4),
            ("age", Type::INT4),
            ("active", Type::BOOL)
        ])
    );
    assert_eq!(simple_ins.rows, vec![raw_row(&["1", "10", "t"])]);

    let simple_upd = raw_simple_query(
        srv.pg_port,
        "UPDATE ret_p2 SET age = 11, active = false WHERE id = 1 RETURNING *",
    )
    .await;
    assert_eq!(simple_upd.columns, simple_ins.columns);
    assert_eq!(simple_upd.rows, vec![raw_row(&["1", "11", "f"])]);

    // Extended-query Describe + Execute for RETURNING *
    let stmt = srv
        .client
        .prepare("INSERT INTO ret_p2 (age, active) VALUES ($1, $2) RETURNING *")
        .await
        .expect("prepare RETURNING *");
    let described: Vec<(&str, u32)> = stmt
        .columns()
        .iter()
        .map(|c| (c.name(), c.type_().oid()))
        .collect();
    assert_eq!(
        described,
        vec![
            ("id", Type::INT4.oid()),
            ("age", Type::INT4.oid()),
            ("active", Type::BOOL.oid()),
        ]
    );
    let rows = srv
        .client
        .query(&stmt, &[&22i32, &true])
        .await
        .expect("execute prepared RETURNING *");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, i32>("id"), 2);
    assert_eq!(rows[0].get::<_, i32>("age"), 22);
    assert!(rows[0].get::<_, bool>("active"));

    // Open schemaless collection with declared + dynamic fields
    srv.exec(
        "CREATE COLLECTION ret_open (id TEXT PRIMARY KEY, age INT) \
         WITH (engine='document_schemaless')",
    )
    .await
    .expect("create ret_open");
    let open_ret = raw_simple_query(
        srv.pg_port,
        "INSERT INTO ret_open (id, age, extra) VALUES ('r1', 33, 'dyn') RETURNING *",
    )
    .await;
    assert_eq!(
        open_ret.columns,
        raw_cols(&[
            ("id", Type::TEXT),
            ("age", Type::INT4),
            ("extra", Type::TEXT)
        ])
    );
    assert_eq!(open_ret.rows, vec![raw_row(&["r1", "33", "dyn"])]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn open_schemaless_select_star_preserves_declared_oids_and_types_dynamic_as_text() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION open_star (id TEXT PRIMARY KEY, age INT, active BOOLEAN) \
         WITH (engine='document_schemaless')",
    )
    .await
    .expect("create open_star");
    srv.exec("INSERT INTO open_star (id, age, active, extra) VALUES ('a', 10, true, 'hello')")
        .await
        .expect("insert open_star");

    let raw = raw_simple_query(srv.pg_port, "SELECT * FROM open_star WHERE id = 'a'").await;
    // `id` first, then byte order for remaining fields: active, age, extra.
    assert_eq!(
        raw.columns,
        raw_cols(&[
            ("id", Type::TEXT),
            ("active", Type::BOOL),
            ("age", Type::INT4),
            ("extra", Type::TEXT),
        ])
    );
    assert_eq!(raw.rows, vec![raw_row(&["a", "t", "10", "hello"])]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_vector_star_and_explicit_render_identically_with_float4_array_oid() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION u10 (id TEXT PRIMARY KEY, emb VECTOR(3)) WITH (engine='document_strict')",
    )
    .await
    .expect("create u10");

    let ret = raw_simple_query(
        srv.pg_port,
        "INSERT INTO u10 (id, emb) VALUES ('a', ARRAY[0.1, 0.2, 0.3]) RETURNING *",
    )
    .await;
    assert_eq!(
        ret.columns,
        raw_cols(&[("id", Type::TEXT), ("emb", Type::FLOAT4_ARRAY)])
    );
    assert_eq!(ret.rows, vec![raw_row(&["a", "{0.1,0.2,0.3}"])]);

    // SELECT emb
    let single = raw_simple_query(srv.pg_port, "SELECT emb FROM u10").await;
    assert_eq!(single.columns, raw_cols(&[("emb", Type::FLOAT4_ARRAY)]));
    assert_eq!(single.rows, vec![raw_row(&["{0.1,0.2,0.3}"])]);

    // SELECT id, emb vs SELECT * (both simple and extended query)
    assert_simple_and_extended_match(
        &srv,
        "SELECT * FROM u10",
        "SELECT id, emb FROM u10",
        &[("id", Type::TEXT), ("emb", Type::FLOAT4_ARRAY)],
        &["a", "{0.1,0.2,0.3}"],
    )
    .await;

    // Extended query advertises FLOAT4_ARRAY (OID 1021) and delivers `{0.1,0.2,0.3}`.
    let rows = srv
        .client
        .query("SELECT * FROM u10", &[])
        .await
        .expect("extended SELECT * FROM u10");
    assert_eq!(rows[0].get::<_, Float4ArrayText>("emb").0, "{0.1,0.2,0.3}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schemaless_vector_array_literal_renders_numeric_json_without_breaking_decimal() {
    let srv = TestServer::start().await;
    srv.exec("CREATE COLLECTION u11").await.expect("create u11");
    srv.exec("INSERT INTO u11 (id, emb) VALUES ('a', ARRAY[0.1, 0.2, 0.3])")
        .await
        .expect("insert u11");

    let emb_only = raw_simple_query(srv.pg_port, "SELECT emb FROM u11").await;
    assert_eq!(emb_only.columns, raw_cols(&[("emb", Type::TEXT)]));
    assert_eq!(emb_only.rows, vec![raw_row(&["[0.1,0.2,0.3]"])]);

    let star = raw_simple_query(srv.pg_port, "SELECT * FROM u11").await;
    assert_eq!(
        star.columns,
        raw_cols(&[("id", Type::TEXT), ("emb", Type::TEXT)])
    );
    assert_eq!(star.rows, vec![raw_row(&["a", "[0.1,0.2,0.3]"])]);

    // UPDATE with ARRAY[...] also stores numeric floats, not strings.
    srv.exec("UPDATE u11 SET emb = ARRAY[0.4, 0.5, 0.6] WHERE id = 'a'")
        .await
        .expect("update u11");
    let updated = raw_simple_query(srv.pg_port, "SELECT emb FROM u11 WHERE id = 'a'").await;
    assert_eq!(updated.rows, vec![raw_row(&["[0.4,0.5,0.6]"])]);

    // Top-level DECIMAL scalars and DECIMAL columns still keep exact scale and precision.
    srv.exec("INSERT INTO u11 (id, price) VALUES ('p1', 12.50)")
        .await
        .expect("insert scalar decimal into u11");
    let price = raw_simple_query(srv.pg_port, "SELECT price FROM u11 WHERE id = 'p1'").await;
    assert_eq!(price.rows, vec![raw_row(&["12.50"])]);

    srv.exec("CREATE COLLECTION u11_dec (id TEXT PRIMARY KEY, price DECIMAL(10, 2))")
        .await
        .expect("create u11_dec");
    srv.exec("INSERT INTO u11_dec (id, price) VALUES ('d1', 12.50)")
        .await
        .expect("insert u11_dec");
    let dec = raw_simple_query(srv.pg_port, "SELECT * FROM u11_dec WHERE id = 'd1'").await;
    assert_eq!(
        dec.columns,
        raw_cols(&[("id", Type::TEXT), ("price", Type::NUMERIC)])
    );
    assert_eq!(dec.rows, vec![raw_row(&["d1", "12.50"])]);
}
