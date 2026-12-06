// SPDX-License-Identifier: BUSL-1.1

//! Wire regression coverage for Issue #533: extended-protocol DML with
//! `RETURNING` and bound primary-key / `NOT NULL` / typed parameters must emit
//! `RowDescription` (`T`) during `Describe` instead of falling back to `NoData`
//! (`n`) before `Execute` emits `DataRow` (`D`), while preserving runtime
//! `NOT NULL` (`23502`) and unique-key (`23505`) checks.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::harness::TestServer;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_postgres::types::Type;

const PROTOCOL_V3: i32 = 196_608;

macro_rules! col_oids {
    ($cols:expr) => {
        $cols
            .iter()
            .map(|c| (c.name(), c.type_().oid()))
            .collect::<Vec<(&str, u32)>>()
    };
}

fn sqlstate(err: &tokio_postgres::Error) -> &str {
    err.as_db_error()
        .unwrap_or_else(|| panic!("expected DbError with SQLSTATE, got {err:?}"))
        .code()
        .code()
}

fn push_framed(buf: &mut Vec<u8>, tag: u8, payload: &[u8]) {
    buf.push(tag);
    buf.extend_from_slice(&((4 + payload.len()) as i32).to_be_bytes());
    buf.extend_from_slice(payload);
}

fn read_cstr(body: &[u8], pos: &mut usize) -> String {
    let start = *pos;
    while body[*pos] != 0 {
        *pos += 1;
    }
    let out = String::from_utf8_lossy(&body[start..*pos]).into_owned();
    *pos += 1;
    out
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

fn parse_row_description(body: &[u8]) -> Vec<(String, u32)> {
    let mut pos = 0usize;
    let count = read_i16(body, &mut pos);
    let mut cols = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let name = read_cstr(body, &mut pos);
        let _table_oid = read_i32(body, &mut pos);
        let _col_attr = read_i16(body, &mut pos);
        let type_oid = read_i32(body, &mut pos) as u32;
        let _type_len = read_i16(body, &mut pos);
        let _type_mod = read_i32(body, &mut pos);
        let _format = read_i16(body, &mut pos);
        cols.push((name, type_oid));
    }
    cols
}

fn parse_data_row(body: &[u8]) -> Vec<Option<String>> {
    let mut pos = 0usize;
    let count = read_i16(body, &mut pos);
    let mut cells = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let len = read_i32(body, &mut pos);
        if len < 0 {
            cells.push(None);
        } else {
            let len = len as usize;
            cells.push(Some(
                String::from_utf8_lossy(&body[pos..pos + len]).into_owned(),
            ));
            pos += len;
        }
    }
    cells
}

async fn read_pg_message(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut hdr = [0u8; 5];
    stream.read_exact(&mut hdr).await.expect("read pg header");
    let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
    let mut body = vec![0u8; len.saturating_sub(4)];
    stream.read_exact(&mut body).await.expect("read pg body");
    (hdr[0], body)
}

/// Drive raw pgwire `Parse + Describe('S') + Bind + Describe('P') + Execute + Sync`
/// to verify exact wire frames (`'T'` before `'D'`, never `'n'`).
async fn assert_raw_extended_returning(
    port: u16,
    stmt_name: &str,
    sql: &str,
    params: &[Option<&str>],
    expected_cols: &[(&str, u32)],
    expected_cells: &[&str],
) {
    let mut stream = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("connect pgwire");
    let startup_kv = b"user\0nodedb\0database\0default\0\0";
    let mut startup = Vec::with_capacity(8 + startup_kv.len());
    startup.extend_from_slice(&((8 + startup_kv.len()) as i32).to_be_bytes());
    startup.extend_from_slice(&PROTOCOL_V3.to_be_bytes());
    startup.extend_from_slice(startup_kv);
    stream.write_all(&startup).await.expect("send startup");
    loop {
        let (tag, body) = read_pg_message(&mut stream).await;
        match tag {
            b'Z' => break,
            b'E' => panic!("startup error: {}", String::from_utf8_lossy(&body)),
            _ => {}
        }
    }

    let mut parse = Vec::new();
    parse.extend_from_slice(stmt_name.as_bytes());
    parse.push(0);
    parse.extend_from_slice(sql.as_bytes());
    parse.push(0);
    parse.extend_from_slice(&0i16.to_be_bytes());

    let mut ds = vec![b'S'];
    ds.extend_from_slice(stmt_name.as_bytes());
    ds.push(0);

    let mut bind = vec![0u8]; // unnamed portal
    bind.extend_from_slice(stmt_name.as_bytes());
    bind.push(0);
    bind.extend_from_slice(&0i16.to_be_bytes()); // text parameter formats
    bind.extend_from_slice(&(params.len() as i16).to_be_bytes());
    for p in params {
        match p {
            Some(text) => {
                bind.extend_from_slice(&(text.len() as i32).to_be_bytes());
                bind.extend_from_slice(text.as_bytes());
            }
            None => bind.extend_from_slice(&(-1i32).to_be_bytes()),
        }
    }
    bind.extend_from_slice(&0i16.to_be_bytes()); // text result formats

    let mut wire = Vec::new();
    push_framed(&mut wire, b'P', &parse);
    push_framed(&mut wire, b'D', &ds);
    push_framed(&mut wire, b'B', &bind);
    push_framed(&mut wire, b'D', b"P\0");
    push_framed(&mut wire, b'E', &[0, 0, 0, 0, 0]);
    push_framed(&mut wire, b'S', &[]);
    stream
        .write_all(&wire)
        .await
        .expect("send extended pipeline");

    let (mut tags, mut row_descs, mut data_rows, mut cmd_tags) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    loop {
        let (tag, body) = read_pg_message(&mut stream).await;
        match tag {
            b'Z' => break,
            b'E' => panic!("wire error for `{sql}`: {}", String::from_utf8_lossy(&body)),
            b'T' => {
                tags.push(tag);
                row_descs.push(parse_row_description(&body));
            }
            b'D' => {
                tags.push(tag);
                data_rows.push(parse_data_row(&body));
            }
            b'C' => {
                tags.push(tag);
                let end = body.iter().position(|b| *b == 0).unwrap_or(body.len());
                cmd_tags.push(String::from_utf8_lossy(&body[..end]).into_owned());
            }
            other => tags.push(other),
        }
    }

    assert!(!tags.contains(&b'n'), "unexpected NoData ('n'): {tags:?}");
    let t_pos = tags.iter().position(|&t| t == b'T').expect("missing 'T'");
    let d_pos = tags.iter().position(|&t| t == b'D').expect("missing 'D'");
    assert!(t_pos < d_pos, "'T' must precede 'D': {tags:?}");
    let expected: Vec<(String, u32)> = expected_cols
        .iter()
        .map(|(n, oid)| ((*n).to_string(), *oid))
        .collect();
    assert_eq!(row_descs, vec![expected.clone(), expected]);
    assert_eq!(
        data_rows,
        vec![
            expected_cells
                .iter()
                .map(|c| Some((*c).to_string()))
                .collect::<Vec<_>>()
        ]
    );
    assert_eq!(cmd_tags, vec!["INSERT 0 1"]);
}

/// Raw pgwire frames check across `document_strict`, `kv`, and `columnar`
/// for both unnamed and named statements.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn raw_extended_describe_emits_row_description_for_bound_pk_returning() {
    let srv = TestServer::start().await;
    for ddl in [
        "CREATE COLLECTION r (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
        "CREATE COLLECTION rk (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')",
        "CREATE COLLECTION rc (id TEXT PRIMARY KEY, n INT) WITH (engine='columnar')",
    ] {
        srv.exec(ddl).await.expect(ddl);
    }

    let (txt, i4) = (Type::TEXT.oid(), Type::INT4.oid());
    for (stmt, sql, params, cols, cells) in [
        (
            "",
            "INSERT INTO r (id, n) VALUES ($1, $2) RETURNING id",
            &[Some("c"), Some("3")][..],
            &[("id", txt)][..],
            &["c"][..],
        ),
        (
            "s_n",
            "INSERT INTO r (id, n) VALUES ($1, $2) RETURNING n",
            &[Some("d"), Some("4")][..],
            &[("n", i4)][..],
            &["4"][..],
        ),
        (
            "s_star",
            "INSERT INTO r (id, n) VALUES ($1, $2) RETURNING *",
            &[Some("f"), Some("6")][..],
            &[("id", txt), ("n", i4)][..],
            &["f", "6"][..],
        ),
        (
            "",
            "INSERT INTO rk (key, value) VALUES ($1, $2) RETURNING key",
            &[Some("k1"), Some("v1")][..],
            &[("key", txt)][..],
            &["k1"][..],
        ),
        (
            "k_star",
            "INSERT INTO rk (key, value) VALUES ($1, $2) RETURNING *",
            &[Some("k2"), Some("v2")][..],
            &[("key", txt), ("value", txt)][..],
            &["k2", "v2"][..],
        ),
        (
            "",
            "INSERT INTO rc (id, n) VALUES ($1, $2) RETURNING id",
            &[Some("c1"), Some("11")][..],
            &[("id", txt)][..],
            &["c1"][..],
        ),
        (
            "c_star",
            "INSERT INTO rc (id, n) VALUES ($1, $2) RETURNING *",
            &[Some("c2"), Some("22")][..],
            &[("id", txt), ("n", i4)][..],
            &["c2", "22"][..],
        ),
    ] {
        assert_raw_extended_returning(srv.pg_port, stmt, sql, params, cols, cells).await;
    }
}

/// `document_strict`: TEXT PK, SERIAL PK (explicit & auto), `NOT NULL` col,
/// unary-negated bound param, `23505`, `23502`, and statement reuse.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_text_serial_and_not_null_extended_returning() {
    let srv = TestServer::start().await;
    for ddl in [
        "CREATE COLLECTION r (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
        "CREATE COLLECTION q (id SERIAL PRIMARY KEY, name TEXT) WITH (engine='document_strict')",
        "CREATE COLLECTION nn (id TEXT PRIMARY KEY, label TEXT NOT NULL) WITH (engine='document_strict')",
    ] {
        srv.exec(ddl).await.expect(ddl);
    }

    let (txt, i4) = (Type::TEXT.oid(), Type::INT4.oid());
    let rows = srv
        .client
        .query(
            "INSERT INTO r (id, n) VALUES ($1, $2) RETURNING id",
            &[&"c", &3i32],
        )
        .await
        .expect("unnamed strict RETURNING id");
    assert_eq!(col_oids!(rows[0].columns()), vec![("id", txt)]);
    assert_eq!(rows[0].get::<_, &str>("id"), "c");

    let rows = srv
        .client
        .query(
            "INSERT INTO r (id, n) VALUES ($1, $2) RETURNING n",
            &[&"d", &4i32],
        )
        .await
        .expect("unnamed strict RETURNING n");
    assert_eq!(col_oids!(rows[0].columns()), vec![("n", i4)]);
    assert_eq!(rows[0].get::<_, i32>("n"), 4);

    let stmt_star = srv
        .client
        .prepare("INSERT INTO r (id, n) VALUES ($1, $2) RETURNING *")
        .await
        .expect("prepare strict RETURNING *");
    assert_eq!(col_oids!(stmt_star.columns()), vec![("id", txt), ("n", i4)]);
    let rows = srv
        .client
        .query(&stmt_star, &[&"f", &6i32])
        .await
        .expect("insert f");
    assert_eq!(
        (rows[0].get::<_, &str>("id"), rows[0].get::<_, i32>("n")),
        ("f", 6)
    );

    let dup = srv
        .client
        .query(&stmt_star, &[&"f", &99i32])
        .await
        .expect_err("dup 23505");
    assert_eq!(sqlstate(&dup), "23505");

    let null_str: Option<&str> = None;
    let null_err = srv
        .client
        .query(&stmt_star, &[&null_str, &7i32])
        .await
        .expect_err("null 23502");
    assert_eq!(sqlstate(&null_err), "23502");

    let reused = srv
        .client
        .query(&stmt_star, &[&"g", &8i32])
        .await
        .expect("reuse stmt");
    assert_eq!(
        (reused[0].get::<_, &str>("id"), reused[0].get::<_, i32>("n")),
        ("g", 8)
    );

    let neg_stmt = srv
        .client
        .prepare_typed(
            "INSERT INTO r (id, n) VALUES ($1, -$2) RETURNING id, n",
            &[Type::TEXT, Type::INT4],
        )
        .await
        .expect("prepare negated bound value RETURNING");
    let neg = srv
        .client
        .query(&neg_stmt, &[&"neg1", &7i32])
        .await
        .expect("negated bound value RETURNING");
    assert_eq!(
        (neg[0].get::<_, &str>("id"), neg[0].get::<_, i32>("n")),
        ("neg1", -7)
    );

    // SERIAL PK with explicit bound id and auto-generated id.
    let stmt_ser = srv
        .client
        .prepare("INSERT INTO q (id, name) VALUES ($1, $2) RETURNING id")
        .await
        .expect("prepare explicit SERIAL PK");
    assert_eq!(col_oids!(stmt_ser.columns()), vec![("id", i4)]);
    let explicit = srv
        .client
        .query(&stmt_ser, &[&100i32, &"alice"])
        .await
        .expect("explicit id");
    assert_eq!(explicit[0].get::<_, i32>("id"), 100);

    let auto = srv
        .client
        .query("INSERT INTO q (name) VALUES ($1) RETURNING id", &[&"bob"])
        .await
        .expect("auto SERIAL PK");
    assert_eq!(col_oids!(auto[0].columns()), vec![("id", i4)]);
    assert!(auto[0].get::<_, i32>("id") >= 1);

    // Non-PK NOT NULL column with bound parameter.
    let stmt_nn = srv
        .client
        .prepare("INSERT INTO nn (id, label) VALUES ($1, $2) RETURNING id, label")
        .await
        .expect("prepare NOT NULL param");
    let ok_nn = srv
        .client
        .query(&stmt_nn, &[&"n1", &"ok"])
        .await
        .expect("non-null");
    assert_eq!(ok_nn[0].get::<_, &str>("label"), "ok");
    let err_nn = srv
        .client
        .query(&stmt_nn, &[&"n2", &null_str])
        .await
        .expect_err("null 23502");
    assert_eq!(sqlstate(&err_nn), "23502");
}

/// `kv`, `columnar`, and `document_schemaless`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_columnar_and_schemaless_extended_returning() {
    let srv = TestServer::start().await;
    for ddl in [
        "CREATE COLLECTION rk (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')",
        "CREATE COLLECTION rc (id TEXT PRIMARY KEY, n INT) WITH (engine='columnar')",
        "CREATE COLLECTION rl (id TEXT PRIMARY KEY, n INT)",
    ] {
        srv.exec(ddl).await.expect(ddl);
    }

    let (txt, i4) = (Type::TEXT.oid(), Type::INT4.oid());
    let null_str: Option<&str> = None;

    let kv_rows = srv
        .client
        .query(
            "INSERT INTO rk (key, value) VALUES ($1, $2) RETURNING key",
            &[&"a", &"va"],
        )
        .await
        .expect("kv RETURNING key");
    assert_eq!(kv_rows[0].get::<_, &str>("key"), "a");

    let kv_star = srv
        .client
        .prepare("INSERT INTO rk (key, value) VALUES ($1, $2) RETURNING *")
        .await
        .unwrap();
    assert_eq!(
        col_oids!(kv_star.columns()),
        vec![("key", txt), ("value", txt)]
    );
    let kv_b = srv.client.query(&kv_star, &[&"b", &"vb"]).await.unwrap();
    assert_eq!(
        (
            kv_b[0].get::<_, &str>("key"),
            kv_b[0].get::<_, &str>("value")
        ),
        ("b", "vb")
    );
    assert_eq!(
        sqlstate(
            &srv.client
                .query(&kv_star, &[&null_str, &"bad"])
                .await
                .unwrap_err()
        ),
        "23502"
    );

    let col_rows = srv
        .client
        .query(
            "INSERT INTO rc (id, n) VALUES ($1, $2) RETURNING id",
            &[&"r1", &10i32],
        )
        .await
        .expect("columnar RETURNING id");
    assert_eq!(col_rows[0].get::<_, &str>("id"), "r1");

    let col_star = srv
        .client
        .prepare("INSERT INTO rc (id, n) VALUES ($1, $2) RETURNING *")
        .await
        .unwrap();
    assert_eq!(col_oids!(col_star.columns()), vec![("id", txt), ("n", i4)]);
    let col_r2 = srv.client.query(&col_star, &[&"r2", &20i32]).await.unwrap();
    assert_eq!(
        (col_r2[0].get::<_, &str>("id"), col_r2[0].get::<_, i32>("n")),
        ("r2", 20)
    );
    assert_eq!(
        sqlstate(
            &srv.client
                .query(&col_star, &[&null_str, &0i32])
                .await
                .unwrap_err()
        ),
        "23502"
    );

    let sl_stmt = srv
        .client
        .prepare("INSERT INTO rl (id, n) VALUES ($1, $2) RETURNING id")
        .await
        .unwrap();
    assert_eq!(col_oids!(sl_stmt.columns()), vec![("id", txt)]);
    let sl = srv
        .client
        .query(&sl_stmt, &[&"s1", &5i32])
        .await
        .expect("schemaless row");
    assert_eq!(sl[0].get::<_, &str>("id"), "s1");
    assert_eq!(
        sqlstate(
            &srv.client
                .query(&sl_stmt, &[&null_str, &5i32])
                .await
                .unwrap_err()
        ),
        "23502"
    );
}

/// `timeseries`, `spatial`, `vector` primary, plus `UPSERT`, `ON CONFLICT DO
/// UPDATE`, `UPDATE`, `MERGE`, and `DELETE` with bound parameters + `RETURNING`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn other_engines_and_dml_forms_extended_returning() {
    let srv = TestServer::start().await;
    for ddl in [
        "CREATE COLLECTION rts (ts TIMESTAMP TIME_KEY, v FLOAT) WITH (engine='timeseries')",
        "CREATE COLLECTION rsp (id TEXT PRIMARY KEY, location GEOMETRY, name TEXT) WITH (engine='spatial')",
        "CREATE COLLECTION rvec (id TEXT PRIMARY KEY, emb VECTOR(3), tag TEXT) \
         WITH (engine='vector', primary='vector', vector_field='emb', dim=3)",
        "CREATE COLLECTION dml_t (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
        "CREATE COLLECTION m_src (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
    ] {
        srv.exec(ddl).await.expect(ddl);
    }

    let ts = UNIX_EPOCH + Duration::from_secs(1_704_067_200);
    let ts_stmt = srv
        .client
        .prepare("INSERT INTO rts (ts, v) VALUES ($1, $2) RETURNING ts, v")
        .await
        .unwrap();
    assert_eq!(
        col_oids!(ts_stmt.columns()),
        vec![("ts", Type::TIMESTAMP.oid()), ("v", Type::FLOAT8.oid())]
    );
    let ts_rows = srv
        .client
        .query(&ts_stmt, &[&ts, &1.5f64])
        .await
        .expect("timeseries RETURNING");
    assert_eq!(ts_rows[0].get::<_, SystemTime>("ts"), ts);
    assert!((ts_rows[0].get::<_, f64>("v") - 1.5).abs() < 1e-9);

    let sp_rows = srv
        .client
        .query(
            "INSERT INTO rsp (id, location, name) VALUES ($1, $2, $3) RETURNING id, name",
            &[
                &"sp1",
                &r#"{"type":"Point","coordinates":[-122.4,37.8]}"#,
                &"SF",
            ],
        )
        .await
        .expect("spatial GeoJSON RETURNING");
    assert_eq!(sp_rows[0].get::<_, &str>("id"), "sp1");
    let sp_fn = srv
        .client
        .prepare_typed(
            "INSERT INTO rsp (id, location, name) VALUES ($1, ST_Point($2, $3), $4) RETURNING id, name",
            &[Type::TEXT, Type::FLOAT8, Type::FLOAT8, Type::TEXT],
        )
        .await
        .expect("prepare ST_Point");
    let sp_fn_rows = srv
        .client
        .query(&sp_fn, &[&"sp2", &-73.98f64, &40.75f64, &"NYC"])
        .await
        .unwrap();
    assert_eq!(sp_fn_rows[0].get::<_, &str>("id"), "sp2");

    let vec_stmt = srv
        .client
        .prepare_typed(
            "INSERT INTO rvec (id, emb, tag) VALUES ($1, $2, $3) RETURNING id, tag",
            &[Type::TEXT, Type::FLOAT4_ARRAY, Type::TEXT],
        )
        .await
        .expect("prepare vector param");
    assert_eq!(
        col_oids!(vec_stmt.columns()),
        vec![("id", Type::TEXT.oid()), ("tag", Type::TEXT.oid())]
    );
    let v1 = vec![1.0f32, 0.0, 0.0];
    assert_eq!(
        srv.client
            .query(&vec_stmt, &[&"v1", &v1, &"a"])
            .await
            .unwrap()[0]
            .get::<_, &str>("id"),
        "v1"
    );
    let vec_arr = srv
        .client
        .prepare_typed(
            "INSERT INTO rvec (id, emb, tag) VALUES ($1, ARRAY[$2, $3, $4], $5) RETURNING id, tag",
            &[
                Type::TEXT,
                Type::FLOAT8,
                Type::FLOAT8,
                Type::FLOAT8,
                Type::TEXT,
            ],
        )
        .await
        .expect("prepare vector ARRAY[...]");
    assert_eq!(
        srv.client
            .query(&vec_arr, &[&"v2", &0.0f64, &1.0f64, &0.0f64, &"b"])
            .await
            .unwrap()[0]
            .get::<_, &str>("id"),
        "v2"
    );

    let up = srv
        .client
        .query(
            "UPSERT INTO dml_t (id, n) VALUES ($1, $2) RETURNING id, n",
            &[&"u1", &10i32],
        )
        .await
        .unwrap();
    assert_eq!(
        (up[0].get::<_, &str>("id"), up[0].get::<_, i32>("n")),
        ("u1", 10)
    );

    let oc_stmt = srv
        .client
        .prepare_typed(
            "INSERT INTO dml_t (id, n) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET n = $3 RETURNING id, n",
            &[Type::TEXT, Type::INT4, Type::INT4],
        )
        .await
        .unwrap();
    let oc = srv
        .client
        .query(&oc_stmt, &[&"u1", &99i32, &25i32])
        .await
        .unwrap();
    assert_eq!(oc[0].get::<_, i32>("n"), 25);

    let upd = srv
        .client
        .prepare("UPDATE dml_t SET id = $1, n = $2 WHERE id = $3 RETURNING id, n")
        .await
        .unwrap();
    assert_eq!(
        col_oids!(upd.columns()),
        vec![("id", Type::TEXT.oid()), ("n", Type::INT4.oid())]
    );
    assert_eq!(
        srv.client
            .query(&upd, &[&"u1", &30i32, &"u1"])
            .await
            .unwrap()[0]
            .get::<_, i32>("n"),
        30
    );
    let null_str: Option<&str> = None;
    assert_eq!(
        sqlstate(
            &srv.client
                .query(&upd, &[&null_str, &31i32, &"u1"])
                .await
                .unwrap_err()
        ),
        "23502"
    );

    srv.exec("INSERT INTO m_src (id, n) VALUES ('u1', 1), ('other', 2)")
        .await
        .unwrap();
    let merge_stmt = srv
        .client
        .prepare_typed(
            "MERGE INTO dml_t USING m_src AS s ON dml_t.id = s.id \
             WHEN MATCHED THEN UPDATE SET n = $1 \
             WHEN NOT MATCHED THEN INSERT (id, n) VALUES ($2, $3) RETURNING id, n",
            &[Type::INT4, Type::TEXT, Type::INT4],
        )
        .await
        .expect("prepare MERGE RETURNING");
    let mut m_pairs: Vec<(String, i32)> = srv
        .client
        .query(&merge_stmt, &[&40i32, &"m2", &50i32])
        .await
        .expect("execute MERGE RETURNING")
        .iter()
        .map(|r| (r.get::<_, String>("id"), r.get::<_, i32>("n")))
        .collect();
    m_pairs.sort();
    assert_eq!(
        m_pairs,
        vec![("m2".to_string(), 50), ("u1".to_string(), 40)]
    );

    let del = srv
        .client
        .query("DELETE FROM dml_t WHERE id = $1 RETURNING id, n", &[&"u1"])
        .await
        .unwrap();
    assert_eq!(
        (del[0].get::<_, &str>("id"), del[0].get::<_, i32>("n")),
        ("u1", 40)
    );
}
