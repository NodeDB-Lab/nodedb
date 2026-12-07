// SPDX-License-Identifier: BUSL-1.1

//! Wire regression coverage for issues #552 and #554:
//! - #552: Extended-protocol `INSERT`/`UPDATE`/`DELETE ... RETURNING *` on
//!   schemaless collections (unnamed and named, with and without parameters,
//!   across Parse+Describe('S')+Bind+Execute, Parse+Bind+Describe('P')+Execute,
//!   and Parse+Bind+Execute without Describe) must apply the write and return
//!   all fields cleanly, matching simple protocol.
//! - #554: Extended-protocol `SELECT *` on schemaless collections (`CREATE
//!   COLLECTION s` and `CREATE COLLECTION sd (id TEXT PRIMARY KEY, title TEXT)`)
//!   must return all undeclared fields present in returned rows.

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_postgres::types::Type;

use crate::harness::TestServer;
use crate::harness::raw_pgwire::{command_tags, error_sqlstate};

const PROTOCOL_V3: i32 = 196_608;

struct ExtWireClient {
    stream: TcpStream,
}

#[derive(Debug, PartialEq, Eq)]
struct ExtOutcome {
    param_oids: Vec<u32>,
    stmt_cols: Vec<(String, u32)>,
    portal_cols: Vec<(String, u32)>,
    no_data_count: usize,
    rows: Vec<Vec<Option<String>>>,
    cmd_tags: Vec<String>,
}

impl ExtWireClient {
    async fn connect(port: u16) -> Self {
        let mut stream = TcpStream::connect(("127.0.0.1", port))
            .await
            .expect("connect");
        let kv = b"user\0nodedb\0database\0default\0\0";
        let mut startup = Vec::with_capacity(8 + kv.len());
        startup.extend_from_slice(&((8 + kv.len()) as i32).to_be_bytes());
        startup.extend_from_slice(&PROTOCOL_V3.to_be_bytes());
        startup.extend_from_slice(kv);
        stream.write_all(&startup).await.expect("send startup");
        let mut client = Self { stream };
        loop {
            let (tag, body) = client.read_msg().await;
            match tag {
                b'Z' => break,
                b'E' => panic!("startup error: {}", String::from_utf8_lossy(&body)),
                _ => {}
            }
        }
        client
    }

    async fn read_msg(&mut self) -> (u8, Vec<u8>) {
        let mut hdr = [0u8; 5];
        self.stream.read_exact(&mut hdr).await.expect("read header");
        let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        let mut body = vec![0u8; len.saturating_sub(4)];
        self.stream.read_exact(&mut body).await.expect("read body");
        (hdr[0], body)
    }

    fn push_frame(out: &mut Vec<u8>, tag: u8, payload: &[u8]) {
        out.push(tag);
        out.extend_from_slice(&((4 + payload.len()) as i32).to_be_bytes());
        out.extend_from_slice(payload);
    }

    fn encode_parse(stmt: &str, sql: &str) -> Vec<u8> {
        let body = [
            stmt.as_bytes(),
            &[0],
            sql.as_bytes(),
            &[0],
            &0i16.to_be_bytes(),
        ]
        .concat();
        let mut frame = Vec::new();
        Self::push_frame(&mut frame, b'P', &body);
        frame
    }

    fn encode_describe(kind: u8, name: &str) -> Vec<u8> {
        let body = [&[kind], name.as_bytes(), &[0]].concat();
        let mut frame = Vec::new();
        Self::push_frame(&mut frame, b'D', &body);
        frame
    }

    fn encode_bind(portal: &str, stmt: &str, params: &[Option<&str>], res_fmts: &[i16]) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(portal.as_bytes());
        body.push(0);
        body.extend_from_slice(stmt.as_bytes());
        body.push(0);
        body.extend_from_slice(&0i16.to_be_bytes());
        body.extend_from_slice(&(params.len() as i16).to_be_bytes());
        for p in params {
            match p {
                Some(t) => {
                    body.extend_from_slice(&(t.len() as i32).to_be_bytes());
                    body.extend_from_slice(t.as_bytes());
                }
                None => body.extend_from_slice(&(-1i32).to_be_bytes()),
            }
        }
        body.extend_from_slice(&(res_fmts.len() as i16).to_be_bytes());
        for &fmt in res_fmts {
            body.extend_from_slice(&fmt.to_be_bytes());
        }
        let mut frame = Vec::new();
        Self::push_frame(&mut frame, b'B', &body);
        frame
    }

    fn encode_execute(portal: &str) -> Vec<u8> {
        let body = [portal.as_bytes(), &[0], &0i32.to_be_bytes()].concat();
        let mut frame = Vec::new();
        Self::push_frame(&mut frame, b'E', &body);
        frame
    }

    fn encode_close(kind: u8, name: &str) -> Vec<u8> {
        let body = [&[kind], name.as_bytes(), &[0]].concat();
        let mut frame = Vec::new();
        Self::push_frame(&mut frame, b'C', &body);
        frame
    }

    async fn send_pipeline(&mut self, wire: &[u8]) -> ExtOutcome {
        self.stream.write_all(wire).await.expect("send extended");
        let mut msgs = Vec::new();
        let mut err: Option<(String, String)> = None;
        loop {
            let (tag, body) = self.read_msg().await;
            match tag {
                b'Z' => break,
                b'E' => {
                    let s = error_sqlstate(&body).unwrap_or_default();
                    err.get_or_insert((s, String::from_utf8_lossy(&body).into_owned()));
                }
                _ => msgs.push((tag, body)),
            }
        }
        if let Some((s, m)) = err {
            panic!("extended pipeline failed ({s}): {m}");
        }
        decode_outcome(&msgs)
    }

    async fn run_mode(
        &mut self,
        mode: &str,
        stmt: &str,
        sql: &str,
        params: &[Option<&str>],
    ) -> ExtOutcome {
        let mut wire = Self::encode_parse(stmt, sql);
        if mode == "describe_stmt" {
            wire.extend_from_slice(&Self::encode_describe(b'S', stmt));
        }
        wire.extend_from_slice(&Self::encode_bind("", stmt, params, &[]));
        if mode == "describe_portal" || mode == "describe_stmt" {
            wire.extend_from_slice(&Self::encode_describe(b'P', ""));
        }
        wire.extend_from_slice(&Self::encode_execute(""));
        if !stmt.is_empty() {
            wire.extend_from_slice(&Self::encode_close(b'S', stmt));
        }
        Self::push_frame(&mut wire, b'S', &[]);
        self.send_pipeline(&wire).await
    }
}

fn read_i16(buf: &[u8], pos: &mut usize) -> i16 {
    let s = buf.get(*pos..*pos + 2).expect("i16");
    *pos += 2;
    i16::from_be_bytes([s[0], s[1]])
}

fn read_i32(buf: &[u8], pos: &mut usize) -> i32 {
    let s = buf.get(*pos..*pos + 4).expect("i32");
    *pos += 4;
    i32::from_be_bytes([s[0], s[1], s[2], s[3]])
}

fn read_cstr(buf: &[u8], pos: &mut usize) -> String {
    let tail = buf.get(*pos..).expect("cstr");
    let end = tail.iter().position(|&b| b == 0).expect("nul");
    *pos += end + 1;
    String::from_utf8_lossy(&tail[..end]).into_owned()
}

fn decode_row_desc(body: &[u8]) -> Vec<(String, u32)> {
    let mut pos = 0;
    let count = read_i16(body, &mut pos).max(0) as usize;
    (0..count)
        .map(|_| {
            let name = read_cstr(body, &mut pos);
            let _ = (read_i32(body, &mut pos), read_i16(body, &mut pos));
            let oid = read_i32(body, &mut pos) as u32;
            let _ = (
                read_i16(body, &mut pos),
                read_i32(body, &mut pos),
                read_i16(body, &mut pos),
            );
            (name, oid)
        })
        .collect()
}

fn decode_data_row(body: &[u8]) -> Vec<Option<String>> {
    let mut pos = 0;
    let count = read_i16(body, &mut pos).max(0) as usize;
    (0..count)
        .map(|_| {
            let len = read_i32(body, &mut pos);
            if len < 0 {
                None
            } else {
                let n = len as usize;
                let bytes = body.get(pos..pos + n).expect("cell");
                pos += n;
                Some(String::from_utf8_lossy(bytes).into_owned())
            }
        })
        .collect()
}

fn decode_outcome(msgs: &[(u8, Vec<u8>)]) -> ExtOutcome {
    let mut param_oids = Vec::new();
    let mut row_descs = Vec::new();
    let mut no_data_count = 0;
    let mut rows = Vec::new();
    for (tag, body) in msgs {
        match *tag {
            b't' => {
                let mut pos = 0;
                let n = read_i16(body, &mut pos).max(0) as usize;
                param_oids = (0..n).map(|_| read_i32(body, &mut pos) as u32).collect();
            }
            b'T' => row_descs.push(decode_row_desc(body)),
            b'n' => no_data_count += 1,
            b'D' => rows.push(decode_data_row(body)),
            _ => {}
        }
    }
    ExtOutcome {
        param_oids,
        stmt_cols: if row_descs.len() >= 2 {
            row_descs[0].clone()
        } else {
            Vec::new()
        },
        portal_cols: row_descs.last().cloned().unwrap_or_default(),
        no_data_count,
        rows,
        cmd_tags: command_tags(msgs),
    }
}

fn text_cols(names: &[&str]) -> Vec<(String, u32)> {
    names
        .iter()
        .map(|n| ((*n).to_owned(), Type::TEXT.oid()))
        .collect()
}

fn some_cells(vals: &[&str]) -> Vec<Vec<Option<String>>> {
    vec![vals.iter().map(|v| Some((*v).to_owned())).collect()]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schemaless_extended_returning_star_insert_update_delete() {
    let srv = TestServer::start().await;
    srv.exec("CREATE COLLECTION rs").await.expect("create rs");
    srv.exec("CREATE COLLECTION rs_decl (id TEXT PRIMARY KEY, tag TEXT) WITH (engine='document_schemaless')")
        .await
        .expect("create rs_decl");

    let mut conn = ExtWireClient::connect(srv.pg_port).await;

    // 1. Parameterized + unparameterized INSERT ... RETURNING * across modes & stmt names.
    for (idx, (mode, stmt_name)) in [
        ("describe_stmt", ""),
        ("describe_portal", ""),
        ("no_describe", ""),
        ("describe_stmt", "ins_named"),
        ("describe_portal", "ins_named"),
        ("no_describe", "ins_named"),
    ]
    .into_iter()
    .enumerate()
    {
        let id = format!("k_{idx}");
        let out = conn
            .run_mode(
                mode,
                stmt_name,
                "INSERT INTO rs (id, n) VALUES ($1, $2) RETURNING *",
                &[Some(&id), Some("42")],
            )
            .await;
        if mode == "describe_stmt" {
            assert_eq!(
                out.param_oids,
                vec![Type::UNKNOWN.oid(), Type::UNKNOWN.oid()]
            );
            assert_eq!(out.stmt_cols, text_cols(&["id", "n"]), "{mode}/{stmt_name}");
        }
        if mode == "no_describe" {
            assert!(out.portal_cols.is_empty(), "{mode}/{stmt_name}");
        } else {
            assert_eq!(
                out.portal_cols,
                text_cols(&["id", "n"]),
                "{mode}/{stmt_name}"
            );
        }
        assert_eq!(out.rows, some_cells(&[&id, "42"]), "{mode}/{stmt_name}");
        assert_eq!(out.cmd_tags, vec!["INSERT 0 1"]);
    }

    let lit = conn
        .run_mode(
            "describe_portal",
            "",
            "INSERT INTO rs (id, n) VALUES ('lit', 77) RETURNING *",
            &[],
        )
        .await;
    assert_eq!(lit.portal_cols, text_cols(&["id", "n"]));
    assert_eq!(lit.rows, some_cells(&["lit", "77"]));

    let mixed = conn
        .run_mode(
            "describe_stmt",
            "ins_mix",
            "INSERT INTO rs (id, extra) VALUES ($1, $2) RETURNING id, *",
            &[Some("mix1"), Some("v")],
        )
        .await;
    assert_eq!(mixed.stmt_cols, text_cols(&["id", "id", "extra"]));
    assert_eq!(mixed.portal_cols, text_cols(&["id", "id", "extra"]));
    assert_eq!(mixed.rows, some_cells(&["mix1", "mix1", "v"]));

    // 2. UPDATE ... RETURNING * with parameters, new dynamic fields, and zero-match predicates.
    for (mode, stmt_name, new_val) in [
        ("describe_stmt", "", "101"),
        ("describe_portal", "", "102"),
        ("no_describe", "upd_star", "103"),
    ] {
        let out = conn
            .run_mode(
                mode,
                stmt_name,
                "UPDATE rs SET n = $1 WHERE id = 'k_0' RETURNING *",
                &[Some(new_val)],
            )
            .await;
        if mode == "no_describe" {
            assert!(out.portal_cols.is_empty(), "{mode}");
        } else {
            assert_eq!(out.portal_cols, text_cols(&["id", "n"]), "{mode}");
        }
        assert_eq!(out.rows, some_cells(&["k_0", new_val]), "{mode}");
        assert_eq!(out.cmd_tags, vec!["UPDATE 1"]);
    }

    let add_note = conn
        .run_mode(
            "describe_portal",
            "upd_add",
            "UPDATE rs SET note = $1 WHERE id = $2 RETURNING *",
            &[Some("hi"), Some("k_0")],
        )
        .await;
    assert_eq!(add_note.portal_cols, text_cols(&["id", "n", "note"]));
    assert_eq!(add_note.rows, some_cells(&["k_0", "103", "hi"]));

    let zero = conn
        .run_mode(
            "describe_portal",
            "",
            "UPDATE rs SET n = $1 WHERE id = 'missing' RETURNING *",
            &[Some("9")],
        )
        .await;
    assert!(zero.rows.is_empty());
    assert_eq!(zero.cmd_tags, vec!["UPDATE 0"]);

    // 3. DELETE ... RETURNING * across modes deletes rows and returns full deleted payloads.
    for (mode, id) in [
        ("describe_stmt", "k_0"),
        ("describe_portal", "k_1"),
        ("no_describe", "k_2"),
    ] {
        let out = conn
            .run_mode(
                mode,
                "",
                "DELETE FROM rs WHERE id = $1 RETURNING *",
                &[Some(id)],
            )
            .await;
        assert!(!out.rows.is_empty(), "{mode} deleted {id}");
        assert_eq!(out.rows[0][0].as_deref(), Some(id), "{mode}");
        assert_eq!(out.cmd_tags, vec!["DELETE 1"]);
    }
    assert_eq!(
        srv.query_text("SELECT id FROM rs ORDER BY id")
            .await
            .expect("remaining"),
        vec!["k_3", "k_4", "k_5", "lit", "mix1"]
    );

    let decl_ins = conn
        .run_mode(
            "describe_stmt",
            "decl_ins",
            "INSERT INTO rs_decl (id, tag, score) VALUES ($1, $2, $3) RETURNING *",
            &[Some("d1"), Some("t"), Some("99")],
        )
        .await;
    assert_eq!(decl_ins.portal_cols, text_cols(&["id", "score", "tag"]));
    assert_eq!(decl_ins.rows, some_cells(&["d1", "99", "t"]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schemaless_extended_select_star_returns_all_undeclared_fields() {
    let srv = TestServer::start().await;
    srv.exec("CREATE COLLECTION s").await.expect("create s");
    srv.exec("INSERT INTO s (id, label, n) VALUES ('a', 'x', 1)")
        .await
        .expect("insert s");
    srv.exec("CREATE COLLECTION sd (id TEXT PRIMARY KEY, title TEXT)")
        .await
        .expect("create sd");
    srv.exec("INSERT INTO sd (id, title, extra) VALUES ('k1', 'hello', 'extra_val')")
        .await
        .expect("insert sd");

    // Simple protocol ground truth.
    assert_eq!(
        srv.query_column_names("SELECT * FROM s WHERE id = 'a'")
            .await
            .expect("s cols"),
        vec!["id", "label", "n"]
    );
    assert_eq!(
        srv.query_column_names("SELECT * FROM sd WHERE id = 'k1'")
            .await
            .expect("sd cols"),
        vec!["id", "extra", "title"]
    );

    // tokio-postgres extended protocol: prepare + query.
    for (sql, id, expected_cols, expected_vals) in [
        (
            "SELECT * FROM s WHERE id = $1",
            "a",
            vec!["id", "label", "n"],
            vec!["a", "x", "1"],
        ),
        (
            "SELECT * FROM sd WHERE id = $1",
            "k1",
            vec!["id", "extra", "title"],
            vec!["k1", "extra_val", "hello"],
        ),
    ] {
        let stmt = srv.client.prepare(sql).await.expect("prepare");
        let stmt_names: Vec<&str> = stmt.columns().iter().map(|c| c.name()).collect();
        assert_eq!(stmt_names, expected_cols, "prepare cols for {sql}");
        let rows = srv
            .client
            .query(&stmt, &[&id])
            .await
            .expect("query prepared");
        assert_eq!(rows.len(), 1);
        let row_names: Vec<&str> = rows[0].columns().iter().map(|c| c.name()).collect();
        assert_eq!(row_names, expected_cols, "exec cols for {sql}");
        let row_vals: Vec<String> = (0..expected_cols.len()).map(|i| rows[0].get(i)).collect();
        assert_eq!(row_vals, expected_vals, "values for {sql}");
    }

    // Raw wire modes: describe_stmt, describe_portal (psql \parse + \bind_named), no_describe.
    let mut conn = ExtWireClient::connect(srv.pg_port).await;
    for (sql, param, cols, vals) in [
        (
            "SELECT * FROM s WHERE id = $1",
            "a",
            &["id", "label", "n"][..],
            &["a", "x", "1"][..],
        ),
        (
            "SELECT * FROM sd WHERE id = $1",
            "k1",
            &["id", "extra", "title"][..],
            &["k1", "extra_val", "hello"][..],
        ),
    ] {
        for mode in ["describe_stmt", "describe_portal", "no_describe"] {
            let out = conn.run_mode(mode, "sel", sql, &[Some(param)]).await;
            if mode == "no_describe" {
                assert!(out.portal_cols.is_empty(), "{mode}: {sql}");
            } else {
                assert_eq!(out.portal_cols, text_cols(cols), "{mode}: {sql}");
            }
            assert_eq!(out.rows, some_cells(vals), "{mode}: {sql}");
        }
    }

    // Binary result format via Describe('P') preserves consistent RowDescription & DataRow.
    let mut bin_wire = ExtWireClient::encode_parse("sel_bin", "SELECT * FROM sd WHERE id = $1");
    bin_wire.extend_from_slice(&ExtWireClient::encode_bind(
        "",
        "sel_bin",
        &[Some("k1")],
        &[1],
    ));
    bin_wire.extend_from_slice(&ExtWireClient::encode_describe(b'P', ""));
    bin_wire.extend_from_slice(&ExtWireClient::encode_execute(""));
    ExtWireClient::push_frame(&mut bin_wire, b'S', &[]);
    let bin_out = conn.send_pipeline(&bin_wire).await;
    assert_eq!(bin_out.portal_cols, text_cols(&["id", "extra", "title"]));
    assert_eq!(bin_out.rows, some_cells(&["k1", "extra_val", "hello"]));

    let mix = conn
        .run_mode(
            "describe_portal",
            "",
            "SELECT id, * FROM s WHERE id = $1",
            &[Some("a")],
        )
        .await;
    assert_eq!(mix.portal_cols, text_cols(&["id", "id", "label", "n"]));
    assert_eq!(mix.rows, some_cells(&["a", "a", "x", "1"]));

    let zero = conn
        .run_mode(
            "describe_portal",
            "",
            "SELECT * FROM s WHERE id = $1",
            &[Some("absent")],
        )
        .await;
    assert_eq!(zero.no_data_count, 1);
    assert!(zero.rows.is_empty());
    assert_eq!(zero.cmd_tags, vec!["SELECT 0"]);
}
