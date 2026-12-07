// SPDX-License-Identifier: BUSL-1.1

//! Wire regression coverage for issues #557 and #558:
//! - #557: SQL `PREPARE`/`EXECUTE`/`DEALLOCATE` and extended-protocol
//!   `Parse`/`Bind`/`Describe`/`Execute`/`Close` share ONE unified per-session
//!   prepared-statement namespace, including `DEALLOCATE PREPARE ALL`,
//!   PostgreSQL identifier case-folding rules, and `DISCARD ALL`.
//! - #558: Duplicate non-empty prepared statement names fail with SQLSTATE
//!   `42P05` across SQL and extended protocol without overwriting the existing
//!   statement, unnamed `Parse("", ...)` still replaces the unnamed slot, and
//!   names become reusable once removed via `DEALLOCATE`, `Close('S')`, or
//!   `DISCARD ALL`.

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_postgres::types::Type;

use crate::harness::TestServer;
use crate::harness::raw_pgwire::{command_tags, error_sqlstate};

const PROTOCOL_V3: i32 = 196_608;

struct PgWireSession {
    stream: TcpStream,
}

#[derive(Debug)]
struct SessionReply {
    msgs: Vec<(u8, Vec<u8>)>,
    rfq: u8,
}

impl PgWireSession {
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
        let mut sess = Self { stream };
        loop {
            let (tag, body) = sess.read_msg().await;
            match tag {
                b'Z' => break,
                b'E' => panic!("startup error: {}", String::from_utf8_lossy(&body)),
                _ => {}
            }
        }
        sess
    }

    async fn read_msg(&mut self) -> (u8, Vec<u8>) {
        let mut hdr = [0u8; 5];
        self.stream.read_exact(&mut hdr).await.expect("read hdr");
        let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        let mut body = vec![0u8; len.saturating_sub(4)];
        self.stream.read_exact(&mut body).await.expect("read body");
        (hdr[0], body)
    }

    fn frame(tag: u8, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(5 + payload.len());
        out.push(tag);
        out.extend_from_slice(&((4 + payload.len()) as i32).to_be_bytes());
        out.extend_from_slice(payload);
        out
    }

    fn frame_parse(stmt: &str, sql: &str, param_oids: &[u32]) -> Vec<u8> {
        let mut body = [stmt.as_bytes(), &[0], sql.as_bytes(), &[0]].concat();
        body.extend_from_slice(&(param_oids.len() as i16).to_be_bytes());
        for oid in param_oids {
            body.extend_from_slice(&oid.to_be_bytes());
        }
        Self::frame(b'P', &body)
    }

    fn frame_bind(stmt: &str, params: &[Option<&str>]) -> Vec<u8> {
        let mut body = [b"\0", stmt.as_bytes(), b"\0"].concat();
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
        body.extend_from_slice(&0i16.to_be_bytes());
        Self::frame(b'B', &body)
    }

    fn frame_target(tag: u8, kind: u8, name: &str) -> Vec<u8> {
        Self::frame(tag, &[&[kind], name.as_bytes(), &[0]].concat())
    }

    async fn send_wire(&mut self, bytes: &[u8]) -> Result<SessionReply, (String, String, u8)> {
        self.stream.write_all(bytes).await.expect("write wire");
        let mut msgs = Vec::new();
        let mut err: Option<(String, String)> = None;
        let rfq = loop {
            let (tag, body) = self.read_msg().await;
            match tag {
                b'Z' => break body[0],
                b'E' => {
                    err.get_or_insert((
                        error_sqlstate(&body).unwrap_or_default(),
                        error_field(&body, b'M').unwrap_or_default(),
                    ));
                }
                _ => msgs.push((tag, body)),
            }
        };
        match err {
            Some((s, m)) => Err((s, m, rfq)),
            None => Ok(SessionReply { msgs, rfq }),
        }
    }

    async fn simple_try(&mut self, sql: &str) -> Result<SessionReply, (String, String, u8)> {
        let body = [sql.as_bytes(), &[0]].concat();
        self.send_wire(&Self::frame(b'Q', &body)).await
    }

    async fn simple_ok(&mut self, sql: &str) -> SessionReply {
        self.simple_try(sql)
            .await
            .unwrap_or_else(|e| panic!("simple_ok `{sql}` failed: {e:?}"))
    }

    async fn parse_oids_try(
        &mut self,
        stmt: &str,
        sql: &str,
        param_oids: &[u32],
    ) -> Result<SessionReply, (String, String, u8)> {
        let wire = [
            Self::frame_parse(stmt, sql, param_oids),
            Self::frame(b'S', &[]),
        ]
        .concat();
        self.send_wire(&wire).await
    }

    async fn parse_try(
        &mut self,
        stmt: &str,
        sql: &str,
    ) -> Result<SessionReply, (String, String, u8)> {
        self.parse_oids_try(stmt, sql, &[]).await
    }

    async fn describe_stmt_try(
        &mut self,
        stmt: &str,
    ) -> Result<SessionReply, (String, String, u8)> {
        let wire = [Self::frame_target(b'D', b'S', stmt), Self::frame(b'S', &[])].concat();
        self.send_wire(&wire).await
    }

    async fn bind_exec_try(
        &mut self,
        stmt: &str,
        params: &[Option<&str>],
    ) -> Result<SessionReply, (String, String, u8)> {
        let wire = [
            Self::frame_bind(stmt, params),
            Self::frame(b'E', &[0, 0, 0, 0, 0]),
            Self::frame(b'S', &[]),
        ]
        .concat();
        self.send_wire(&wire).await
    }

    async fn close_stmt(&mut self, stmt: &str) {
        let wire = [Self::frame_target(b'C', b'S', stmt), Self::frame(b'S', &[])].concat();
        let reply = self
            .send_wire(&wire)
            .await
            .expect("Close('S') must succeed");
        assert!(reply.msgs.iter().any(|(t, _)| *t == b'3'));
    }
}

fn error_field(body: &[u8], target: u8) -> Option<String> {
    let mut rest = body;
    while let Some((&code, tail)) = rest.split_first() {
        if code == 0 {
            break;
        }
        let end = tail.iter().position(|b| *b == 0).unwrap_or(tail.len());
        if code == target {
            return tail
                .get(..end)
                .map(|s| String::from_utf8_lossy(s).into_owned());
        }
        rest = tail.get(end + 1..).unwrap_or_default();
    }
    None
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

fn decode_param_oids(msgs: &[(u8, Vec<u8>)]) -> Vec<u32> {
    msgs.iter()
        .find(|(t, _)| *t == b't')
        .map(|(_, body)| {
            let mut pos = 0;
            let n = read_i16(body, &mut pos).max(0) as usize;
            (0..n).map(|_| read_i32(body, &mut pos) as u32).collect()
        })
        .unwrap_or_default()
}

fn decode_row_desc(msgs: &[(u8, Vec<u8>)]) -> Vec<(String, u32)> {
    msgs.iter()
        .find(|(t, _)| *t == b'T')
        .map(|(_, body)| {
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
        })
        .unwrap_or_default()
}

fn decode_rows(msgs: &[(u8, Vec<u8>)]) -> Vec<Vec<Option<String>>> {
    msgs.iter()
        .filter(|(t, _)| *t == b'D')
        .map(|(_, body)| {
            let mut pos = 0;
            let count = read_i16(body, &mut pos).max(0) as usize;
            (0..count)
                .map(|_| match read_i32(body, &mut pos) {
                    len if len < 0 => None,
                    len => {
                        let n = len as usize;
                        let bytes = body.get(pos..pos + n).expect("cell");
                        pos += n;
                        Some(String::from_utf8_lossy(bytes).into_owned())
                    }
                })
                .collect()
        })
        .collect()
}

fn assert_stmt_err(err: (String, String, u8), code: &str, expected_name: &str, suffix: &str) {
    assert_eq!(
        err.0, code,
        "expected {code} for `{expected_name}`, got {err:?}"
    );
    assert_eq!(
        err.1,
        format!("prepared statement \"{expected_name}\" {suffix}")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_prepare_accessible_via_extended_protocol_and_close() {
    let srv = TestServer::start().await;
    srv.exec("CREATE COLLECTION items_557 (id INT PRIMARY KEY, label TEXT) WITH (engine='document_strict')")
        .await
        .expect("create collection");
    srv.exec("INSERT INTO items_557 (id, label) VALUES (1, 'one'), (2, 'two')")
        .await
        .expect("seed rows");

    let mut conn = PgWireSession::connect(srv.pg_port).await;
    let prep = conn
        .simple_ok("PREPARE s_typed (INT) AS SELECT id, label FROM items_557 WHERE id = $1")
        .await;
    assert_eq!(command_tags(&prep.msgs), vec!["PREPARE"]);

    // Extended Describe('S'), Bind, Execute work on the SQL-prepared statement.
    let desc = conn
        .describe_stmt_try("s_typed")
        .await
        .expect("Describe SQL stmt");
    assert_eq!(decode_param_oids(&desc.msgs), vec![Type::INT4.oid()]);
    assert_eq!(
        decode_row_desc(&desc.msgs),
        vec![
            ("id".into(), Type::INT4.oid()),
            ("label".into(), Type::TEXT.oid())
        ]
    );
    let exec = conn
        .bind_exec_try("s_typed", &[Some("2")])
        .await
        .expect("Bind+Exec SQL stmt");
    assert_eq!(
        decode_rows(&exec.msgs),
        vec![vec![Some("2".into()), Some("two".into())]]
    );
    assert_eq!(command_tags(&exec.msgs), vec!["SELECT 1"]);

    // SQL PREPARE without explicit types infers parameter OID and executes via wire.
    conn.simple_ok("PREPARE s_inferred AS SELECT label FROM items_557 WHERE id = $1")
        .await;
    let inf_desc = conn
        .describe_stmt_try("s_inferred")
        .await
        .expect("Describe inferred");
    assert_eq!(decode_param_oids(&inf_desc.msgs), vec![Type::INT4.oid()]);
    let inf_exec = conn
        .bind_exec_try("s_inferred", &[Some("1")])
        .await
        .expect("Bind+Exec inferred");
    assert_eq!(decode_rows(&inf_exec.msgs), vec![vec![Some("one".into())]]);

    // Protocol Close('S', "s_typed") removes the SQL-prepared statement for both protocols.
    conn.close_stmt("s_typed").await;
    assert_stmt_err(
        conn.simple_try("EXECUTE s_typed(1)")
            .await
            .expect_err("SQL EXECUTE"),
        "26000",
        "s_typed",
        "does not exist",
    );
    assert_stmt_err(
        conn.simple_try("DEALLOCATE s_typed")
            .await
            .expect_err("SQL DEALLOCATE"),
        "26000",
        "s_typed",
        "does not exist",
    );
    assert_stmt_err(
        conn.describe_stmt_try("s_typed")
            .await
            .expect_err("wire Describe"),
        "26000",
        "s_typed",
        "does not exist",
    );
    assert_stmt_err(
        conn.bind_exec_try("s_typed", &[Some("1")])
            .await
            .expect_err("wire Bind"),
        "26000",
        "s_typed",
        "does not exist",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wire_parse_accessible_via_sql_execute_and_deallocate() {
    let srv = TestServer::start().await;
    srv.exec("CREATE COLLECTION items_w (id INT PRIMARY KEY, label TEXT) WITH (engine='document_strict')")
        .await
        .expect("create collection");
    srv.exec("INSERT INTO items_w (id, label) VALUES (10, 'ten')")
        .await
        .expect("seed rows");

    let mut conn = PgWireSession::connect(srv.pg_port).await;

    // Protocol Parse with explicit OIDs -> SQL EXECUTE.
    conn.parse_oids_try(
        "w_add",
        "SELECT $1::int + $2::int AS sum",
        &[Type::INT4.oid(), Type::INT4.oid()],
    )
    .await
    .expect("Parse w_add");
    assert_eq!(
        decode_rows(&conn.simple_ok("EXECUTE w_add(19, 23)").await.msgs),
        vec![vec![Some("42".into())]]
    );

    // SQL EXECUTE preserves numeric vs quoted string vs quoted NULL vs NULL vs commas/quotes.
    conn.parse_try(
        "w_vals",
        "SELECT $1 AS n, $2 AS s, $3 AS q, $4 AS qs, CASE WHEN $5 IS NULL THEN 'nil' ELSE 'set' END AS k",
    )
    .await
    .expect("Parse w_vals");
    let vals_res = conn
        .simple_ok("EXECUTE w_vals(42, '42', 'it''s, NULL', 'NULL', NULL)")
        .await;
    assert_eq!(
        decode_row_desc(&vals_res.msgs),
        vec![
            ("n".into(), Type::INT4.oid()),
            ("s".into(), Type::TEXT.oid()),
            ("q".into(), Type::TEXT.oid()),
            ("qs".into(), Type::TEXT.oid()),
            ("k".into(), Type::TEXT.oid()),
        ]
    );
    assert_eq!(
        decode_rows(&vals_res.msgs),
        vec![vec![
            Some("42".into()),
            Some("42".into()),
            Some("it's, NULL".into()),
            Some("NULL".into()),
            Some("nil".into())
        ]]
    );

    // Wrong parameter count -> 08P01; missing -> 26000.
    assert_eq!(
        conn.simple_try("EXECUTE w_add(1)")
            .await
            .expect_err("wrong count")
            .0,
        "08P01"
    );
    assert_stmt_err(
        conn.simple_try("EXECUTE absent_s")
            .await
            .expect_err("missing"),
        "26000",
        "absent_s",
        "does not exist",
    );

    // Empty wire-parsed statement -> SQL EXECUTE answers EmptyQueryResponse, rejects args.
    conn.parse_try("w_empty", "").await.expect("Parse empty");
    assert!(
        conn.simple_ok("EXECUTE w_empty")
            .await
            .msgs
            .iter()
            .any(|(t, _)| *t == b'I')
    );
    assert_eq!(
        conn.simple_try("EXECUTE w_empty(1)")
            .await
            .expect_err("empty with arg")
            .0,
        "08P01"
    );

    // SQL DEALLOCATE & DEALLOCATE PREPARE remove wire-parsed statements for both protocols.
    assert_eq!(
        command_tags(&conn.simple_ok("DEALLOCATE w_vals").await.msgs),
        vec!["DEALLOCATE"]
    );
    assert_stmt_err(
        conn.bind_exec_try("w_vals", &[])
            .await
            .expect_err("wire after DEALLOCATE"),
        "26000",
        "w_vals",
        "does not exist",
    );
    assert_stmt_err(
        conn.simple_try("EXECUTE w_vals(1, 'a', 'b', 'c', NULL)")
            .await
            .expect_err("SQL after DEALLOCATE"),
        "26000",
        "w_vals",
        "does not exist",
    );

    assert_eq!(
        command_tags(&conn.simple_ok("DEALLOCATE PREPARE w_add").await.msgs),
        vec!["DEALLOCATE"]
    );
    assert_stmt_err(
        conn.describe_stmt_try("w_add")
            .await
            .expect_err("Describe after DEALLOCATE PREPARE"),
        "26000",
        "w_add",
        "does not exist",
    );

    assert_stmt_err(
        conn.simple_try("DEALLOCATE missing_a")
            .await
            .expect_err("missing a"),
        "26000",
        "missing_a",
        "does not exist",
    );
    assert_stmt_err(
        conn.simple_try("DEALLOCATE PREPARE missing_b")
            .await
            .expect_err("missing b"),
        "26000",
        "missing_b",
        "does not exist",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deallocate_all_prepare_all_case_folding_and_discard_all() {
    let srv = TestServer::start().await;
    let mut conn = PgWireSession::connect(srv.pg_port).await;

    // Unquoted SQL identifier folds to lowercase; quoted preserves case.
    conn.simple_ok("PREPARE MyMixed AS SELECT 1").await;
    conn.simple_ok("PREPARE \"QuotedCase\" AS SELECT 2").await;
    assert_eq!(
        decode_rows(&conn.simple_ok("EXECUTE mymixed").await.msgs),
        vec![vec![Some("1".into())]]
    );
    assert!(conn.describe_stmt_try("mymixed").await.is_ok());
    assert_stmt_err(
        conn.describe_stmt_try("MyMixed")
            .await
            .expect_err("case folded"),
        "26000",
        "MyMixed",
        "does not exist",
    );

    assert_eq!(
        decode_rows(
            &conn
                .bind_exec_try("QuotedCase", &[])
                .await
                .expect("wire QuotedCase")
                .msgs
        ),
        vec![vec![Some("2".into())]]
    );
    assert_stmt_err(
        conn.simple_try("EXECUTE quotedcase")
            .await
            .expect_err("unquoted"),
        "26000",
        "quotedcase",
        "does not exist",
    );

    // Wire Parse preserves exact case; SQL accesses quoted exact name; DEALLOCATE [PREPARE] "ALL" removes only literal "ALL".
    conn.parse_try("WireMixed", "SELECT 3")
        .await
        .expect("Parse WireMixed");
    conn.parse_try("ALL", "SELECT 4")
        .await
        .expect("Parse literal ALL");
    conn.parse_try("", "SELECT 99")
        .await
        .expect("Parse unnamed");
    assert_eq!(
        decode_rows(&conn.simple_ok("EXECUTE \"WireMixed\"").await.msgs),
        vec![vec![Some("3".into())]]
    );
    assert_stmt_err(
        conn.simple_try("EXECUTE WireMixed")
            .await
            .expect_err("folded"),
        "26000",
        "wiremixed",
        "does not exist",
    );

    conn.simple_ok("DEALLOCATE PREPARE \"ALL\"").await;
    assert_stmt_err(
        conn.describe_stmt_try("ALL")
            .await
            .expect_err("literal ALL removed"),
        "26000",
        "ALL",
        "does not exist",
    );
    assert!(conn.describe_stmt_try("mymixed").await.is_ok());

    // DEALLOCATE ALL clears all named statements (SQL + wire), leaving unnamed intact.
    assert_eq!(
        command_tags(&conn.simple_ok("DEALLOCATE ALL").await.msgs),
        vec!["DEALLOCATE ALL"]
    );
    for gone in ["mymixed", "QuotedCase", "WireMixed"] {
        assert_stmt_err(
            conn.describe_stmt_try(gone)
                .await
                .expect_err("gone after DEALLOCATE ALL"),
            "26000",
            gone,
            "does not exist",
        );
    }
    assert_eq!(
        decode_rows(
            &conn
                .bind_exec_try("", &[])
                .await
                .expect("unnamed survives")
                .msgs
        ),
        vec![vec![Some("99".into())]]
    );

    // DEALLOCATE PREPARE ALL clears all named statements (SQL + wire), leaving unnamed intact.
    conn.simple_ok("PREPARE sql_two AS SELECT 10").await;
    conn.parse_try("wire_two", "SELECT 20")
        .await
        .expect("Parse wire_two");
    assert_eq!(
        command_tags(
            &conn
                .simple_ok("/* c */ DEALLOCATE  PREPARE  ALL")
                .await
                .msgs
        ),
        vec!["DEALLOCATE ALL"]
    );
    assert_stmt_err(
        conn.simple_try("EXECUTE sql_two")
            .await
            .expect_err("sql_two gone"),
        "26000",
        "sql_two",
        "does not exist",
    );
    assert_stmt_err(
        conn.bind_exec_try("wire_two", &[])
            .await
            .expect_err("wire_two gone"),
        "26000",
        "wire_two",
        "does not exist",
    );
    assert_eq!(
        decode_rows(
            &conn
                .bind_exec_try("", &[])
                .await
                .expect("unnamed survives PREPARE ALL")
                .msgs
        ),
        vec![vec![Some("99".into())]]
    );

    // DISCARD ALL clears SQL named, wire named, and unnamed statements.
    conn.simple_ok("PREPARE sql_three AS SELECT 30").await;
    conn.parse_try("wire_three", "SELECT 40")
        .await
        .expect("Parse wire_three");
    conn.simple_ok("DISCARD ALL").await;
    assert_stmt_err(
        conn.simple_try("EXECUTE sql_three")
            .await
            .expect_err("sql_three discarded"),
        "26000",
        "sql_three",
        "does not exist",
    );
    assert_stmt_err(
        conn.bind_exec_try("wire_three", &[])
            .await
            .expect_err("wire_three discarded"),
        "26000",
        "wire_three",
        "does not exist",
    );
    assert_stmt_err(
        conn.bind_exec_try("", &[])
            .await
            .expect_err("unnamed discarded"),
        "26000",
        "",
        "does not exist",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn duplicate_names_fail_42p05_unnamed_replaces_and_deallocate_allows_reprepare() {
    let srv = TestServer::start().await;
    let mut c1 = PgWireSession::connect(srv.pg_port).await;
    let mut c2 = PgWireSession::connect(srv.pg_port).await;

    // 1. All 4 duplicate combinations fail with 42P05 and preserve original intact.
    c1.simple_ok("PREPARE dup_ss AS SELECT 10").await;
    assert_stmt_err(
        c1.simple_try("PREPARE dup_ss AS SELECT 99")
            .await
            .expect_err("SQL->SQL"),
        "42P05",
        "dup_ss",
        "already exists",
    );
    assert_eq!(
        decode_rows(&c1.simple_ok("EXECUTE dup_ss").await.msgs),
        vec![vec![Some("10".into())]]
    );

    c1.parse_try("dup_ww", "SELECT 20")
        .await
        .expect("Wire dup_ww");
    assert_stmt_err(
        c1.parse_try("dup_ww", "SELECT 99")
            .await
            .expect_err("Wire->Wire"),
        "42P05",
        "dup_ww",
        "already exists",
    );
    assert_eq!(
        decode_rows(&c1.bind_exec_try("dup_ww", &[]).await.expect("orig ww").msgs),
        vec![vec![Some("20".into())]]
    );

    c1.simple_ok("PREPARE dup_sw AS SELECT 30").await;
    assert_stmt_err(
        c1.parse_try("dup_sw", "SELECT 99")
            .await
            .expect_err("SQL->Wire"),
        "42P05",
        "dup_sw",
        "already exists",
    );
    assert_eq!(
        decode_rows(&c1.bind_exec_try("dup_sw", &[]).await.expect("orig sw").msgs),
        vec![vec![Some("30".into())]]
    );

    c1.parse_try("dup_ws", "SELECT 40")
        .await
        .expect("Wire dup_ws");
    assert_stmt_err(
        c1.simple_try("PREPARE dup_ws AS SELECT 99")
            .await
            .expect_err("Wire->SQL"),
        "42P05",
        "dup_ws",
        "already exists",
    );
    assert_eq!(
        decode_rows(&c1.simple_ok("EXECUTE dup_ws").await.msgs),
        vec![vec![Some("40".into())]]
    );

    // Case-folded SQL duplicate + empty wire duplicate.
    c1.simple_ok("PREPARE CaseDup AS SELECT 50").await;
    assert_stmt_err(
        c1.parse_try("casedup", "SELECT 99")
            .await
            .expect_err("folded wire"),
        "42P05",
        "casedup",
        "already exists",
    );
    c1.parse_try("CaseDup", "SELECT 51")
        .await
        .expect("exact-case wire distinct");
    assert_stmt_err(
        c1.simple_try("PREPARE \"CaseDup\" AS SELECT 99")
            .await
            .expect_err("quoted dup"),
        "42P05",
        "CaseDup",
        "already exists",
    );

    c1.parse_try("dup_empty", "").await.expect("empty Parse");
    assert_stmt_err(
        c1.parse_try("dup_empty", "SELECT 1")
            .await
            .expect_err("empty->Wire"),
        "42P05",
        "dup_empty",
        "already exists",
    );
    assert_stmt_err(
        c1.simple_try("PREPARE dup_empty AS SELECT 1")
            .await
            .expect_err("empty->SQL"),
        "42P05",
        "dup_empty",
        "already exists",
    );
    assert!(
        c1.simple_ok("EXECUTE dup_empty")
            .await
            .msgs
            .iter()
            .any(|(t, _)| *t == b'I')
    );

    // 2. Unnamed statement ("") replaces cleanly every time.
    c1.parse_try("", "SELECT 101").await.expect("unnamed 1");
    assert_eq!(
        decode_rows(&c1.bind_exec_try("", &[]).await.expect("exec 101").msgs),
        vec![vec![Some("101".into())]]
    );
    c1.parse_try("", "SELECT 202")
        .await
        .expect("unnamed 2 replaces");
    assert_eq!(
        decode_rows(&c1.bind_exec_try("", &[]).await.expect("exec 202").msgs),
        vec![vec![Some("202".into())]]
    );
    c1.parse_try("", "").await.expect("unnamed empty replaces");
    assert!(
        c1.bind_exec_try("", &[])
            .await
            .expect("exec empty")
            .msgs
            .iter()
            .any(|(t, _)| *t == b'I')
    );

    // 3. Removing a named statement allows preparing that name again.
    c1.simple_ok("DEALLOCATE dup_ss").await;
    c1.simple_ok("PREPARE dup_ss AS SELECT 110").await;
    assert_eq!(
        decode_rows(&c1.simple_ok("EXECUTE dup_ss").await.msgs),
        vec![vec![Some("110".into())]]
    );

    c1.close_stmt("dup_ww").await;
    c1.parse_try("dup_ww", "SELECT 120")
        .await
        .expect("re-Parse after Close('S')");
    assert_eq!(
        decode_rows(
            &c1.bind_exec_try("dup_ww", &[])
                .await
                .expect("exec new ww")
                .msgs
        ),
        vec![vec![Some("120".into())]]
    );

    c1.simple_ok("DEALLOCATE PREPARE ALL").await;
    c1.parse_try("dup_sw", "SELECT 130")
        .await
        .expect("re-Parse after DEALLOCATE PREPARE ALL");

    // 4. Failed PREPARE / Parse must not reserve the name.
    assert_eq!(
        c1.simple_try("PREPARE fail_s AS SELECT * FROM missing_tbl_558")
            .await
            .expect_err("bad sql")
            .0,
        "42P01"
    );
    c1.simple_ok("PREPARE fail_s AS SELECT 7").await;
    assert_eq!(
        c1.parse_try("fail_w", "SELECT * FROM missing_tbl_558")
            .await
            .expect_err("bad wire")
            .0,
        "42P01"
    );
    c1.parse_try("fail_w", "SELECT 8")
        .await
        .expect("re-Parse after failed Parse");

    // 5. Duplicate inside a transaction block aborts the block ('E'), preserves statement after ROLLBACK.
    c1.simple_ok("BEGIN").await;
    c1.simple_ok("PREPARE txn_dup AS SELECT 555").await;
    let err_txn = c1
        .parse_try("txn_dup", "SELECT 666")
        .await
        .expect_err("dup in txn");
    assert_eq!(err_txn.2, b'E');
    assert_stmt_err(err_txn, "42P05", "txn_dup", "already exists");
    assert_eq!(c1.simple_ok("ROLLBACK").await.rfq, b'I');
    assert_eq!(
        decode_rows(&c1.simple_ok("EXECUTE txn_dup").await.msgs),
        vec![vec![Some("555".into())]]
    );

    // 6. Pipelined duplicate Parse before Sync rejects second with 42P05 and preserves first.
    let pipe = [
        PgWireSession::frame_parse("pipe_dup", "SELECT 801", &[]),
        PgWireSession::frame_parse("pipe_dup", "SELECT 802", &[]),
        PgWireSession::frame(b'S', &[]),
    ]
    .concat();
    assert_stmt_err(
        c1.send_wire(&pipe).await.expect_err("pipelined dup"),
        "42P05",
        "pipe_dup",
        "already exists",
    );
    assert_eq!(
        decode_rows(&c1.simple_ok("EXECUTE pipe_dup").await.msgs),
        vec![vec![Some("801".into())]]
    );

    // 7. Session isolation: second connection owns an independent statement namespace.
    c2.parse_try("dup_sw", "SELECT 777")
        .await
        .expect("c2 independent namespace");
    assert_eq!(
        decode_rows(&c2.bind_exec_try("dup_sw", &[]).await.expect("c2 exec").msgs),
        vec![vec![Some("777".into())]]
    );
    assert_eq!(
        decode_rows(
            &c1.bind_exec_try("dup_sw", &[])
                .await
                .expect("c1 intact")
                .msgs
        ),
        vec![vec![Some("130".into())]]
    );
}
