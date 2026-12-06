// SPDX-License-Identifier: BUSL-1.1

//! Wire regression coverage for issues #544, #545, and #546:
//! - #544: `COMMIT|END|ROLLBACK|ABORT ... AND CHAIN` / `AND NO CHAIN`, characteristic
//!   preservation (`READ ONLY` / `READ WRITE`), `25P01` outside transaction blocks,
//!   and simple + extended protocols.
//! - #545: `ReadyForQuery` status byte (`I` / `T` / `E`) on both simple and
//!   extended (`Sync`) protocols, including `E -> T` on `ROLLBACK TO SAVEPOINT`,
//!   `T -> T` and `E -> T` on `AND CHAIN`, `T -> I` on `COMMIT`/`ROLLBACK`, and
//!   multi-statement batches.
//! - #546: `DISCARD ALL | PLANS | SEQUENCES | TEMP | TEMPORARY` under password
//!   and trust authentication, preserving database and session-registry
//!   bindings across single/multi-statement and extended queries, resetting
//!   parameters/prepared statements/sequences/temp tables, and rejecting `25001`
//!   inside open transaction blocks without rolling back or resetting.

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_postgres::SimpleQueryMessage;

use crate::harness::TestServer;
use crate::harness::raw_pgwire::{command_tags, error_sqlstate};

const PROTOCOL_V3: i32 = 196_608; // 0x0003_0000

/// Raw PostgreSQL v3 wire client exposing exact `ReadyForQuery` status bytes
/// on both simple queries and extended-protocol pipelines.
struct WireClient {
    stream: TcpStream,
}

impl WireClient {
    async fn connect(port: u16, user: &str, database: &str) -> Self {
        let stream = TcpStream::connect(("127.0.0.1", port))
            .await
            .expect("connect to pgwire port");

        let mut params = Vec::new();
        params.extend_from_slice(b"user\0");
        params.extend_from_slice(user.as_bytes());
        params.push(0);
        params.extend_from_slice(b"database\0");
        params.extend_from_slice(database.as_bytes());
        params.push(0);
        params.push(0);

        let total = 4 + 4 + params.len();
        let mut startup = Vec::new();
        startup.extend_from_slice(&(total as i32).to_be_bytes());
        startup.extend_from_slice(&PROTOCOL_V3.to_be_bytes());
        startup.extend_from_slice(&params);

        let mut client = Self { stream };
        client
            .stream
            .write_all(&startup)
            .await
            .expect("send startup");
        loop {
            let (tag, body) = client.read_message().await;
            match tag {
                b'Z' => {
                    assert_eq!(body, vec![b'I'], "initial ReadyForQuery must be Idle");
                    break;
                }
                b'E' => panic!("startup error: {}", String::from_utf8_lossy(&body)),
                _ => {}
            }
        }
        client
    }

    async fn read_message(&mut self) -> (u8, Vec<u8>) {
        let mut tag = [0u8; 1];
        self.stream
            .read_exact(&mut tag)
            .await
            .expect("read message tag");
        let mut len_buf = [0u8; 4];
        self.stream
            .read_exact(&mut len_buf)
            .await
            .expect("read message length");
        let len = i32::from_be_bytes(len_buf) as usize;
        let mut body = vec![0u8; len - 4];
        self.stream
            .read_exact(&mut body)
            .await
            .expect("read message body");
        (tag[0], body)
    }

    async fn read_until_rfq(
        &mut self,
    ) -> Result<(Vec<(u8, Vec<u8>)>, u8), (Vec<(u8, Vec<u8>)>, Vec<u8>, u8)> {
        let mut msgs = Vec::new();
        let mut error = None;
        let rfq;
        loop {
            let (tag, body) = self.read_message().await;
            match tag {
                b'Z' => {
                    rfq = *body.first().expect("ReadyForQuery status byte");
                    break;
                }
                b'E' => {
                    error.get_or_insert(body);
                }
                _ => msgs.push((tag, body)),
            }
        }
        match error {
            Some(err_body) => Err((msgs, err_body, rfq)),
            None => Ok((msgs, rfq)),
        }
    }

    async fn simple_ok(&mut self, sql: &str) -> (Vec<(u8, Vec<u8>)>, u8) {
        self.send_simple(sql).await;
        match self.read_until_rfq().await {
            Ok(res) => res,
            Err((_, err, rfq)) => panic!(
                "simple query `{sql}` failed (rfq={}): {:?}",
                rfq as char,
                error_message(&err)
            ),
        }
    }

    async fn simple_err(&mut self, sql: &str) -> (Vec<(u8, Vec<u8>)>, Vec<u8>, u8) {
        self.send_simple(sql).await;
        match self.read_until_rfq().await {
            Ok((msgs, rfq)) => panic!(
                "simple query `{sql}` unexpectedly succeeded (rfq={}, tags={:?})",
                rfq as char,
                command_tags(&msgs)
            ),
            Err(res) => res,
        }
    }

    async fn send_simple(&mut self, sql: &str) {
        let mut qbody = sql.as_bytes().to_vec();
        qbody.push(0);
        let mut frame = vec![b'Q'];
        frame.extend_from_slice(&((4 + qbody.len()) as i32).to_be_bytes());
        frame.extend_from_slice(&qbody);
        self.stream
            .write_all(&frame)
            .await
            .expect("send simple query");
    }

    fn push_frame(out: &mut Vec<u8>, tag: u8, body: &[u8]) {
        out.push(tag);
        out.extend_from_slice(&((4 + body.len()) as i32).to_be_bytes());
        out.extend_from_slice(body);
    }

    fn encode_parse(stmt_name: &str, sql: &str) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(stmt_name.as_bytes());
        body.push(0);
        body.extend_from_slice(sql.as_bytes());
        body.push(0);
        body.extend_from_slice(&0u16.to_be_bytes());
        let mut frame = Vec::new();
        Self::push_frame(&mut frame, b'P', &body);
        frame
    }

    fn encode_bind(portal: &str, stmt_name: &str) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(portal.as_bytes());
        body.push(0);
        body.extend_from_slice(stmt_name.as_bytes());
        body.push(0);
        body.extend_from_slice(&0u16.to_be_bytes());
        body.extend_from_slice(&0u16.to_be_bytes());
        body.extend_from_slice(&0u16.to_be_bytes());
        let mut frame = Vec::new();
        Self::push_frame(&mut frame, b'B', &body);
        frame
    }

    fn encode_execute(portal: &str) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(portal.as_bytes());
        body.push(0);
        body.extend_from_slice(&0i32.to_be_bytes());
        let mut frame = Vec::new();
        Self::push_frame(&mut frame, b'E', &body);
        frame
    }

    fn encode_sync() -> Vec<u8> {
        vec![b'S', 0, 0, 0, 4]
    }

    async fn extended_one(&mut self, sql: &str) -> Result<(Vec<(u8, Vec<u8>)>, u8), (Vec<u8>, u8)> {
        let mut buf = Vec::new();
        buf.extend_from_slice(&Self::encode_parse("", sql));
        buf.extend_from_slice(&Self::encode_bind("", ""));
        buf.extend_from_slice(&Self::encode_execute(""));
        buf.extend_from_slice(&Self::encode_sync());
        self.stream
            .write_all(&buf)
            .await
            .expect("send extended pipeline");
        match self.read_until_rfq().await {
            Ok((msgs, rfq)) => Ok((msgs, rfq)),
            Err((_, err, rfq)) => Err((err, rfq)),
        }
    }

    async fn parse_sync(&mut self, stmt_name: &str, sql: &str) -> Result<u8, (Vec<u8>, u8)> {
        let mut buf = Vec::new();
        buf.extend_from_slice(&Self::encode_parse(stmt_name, sql));
        buf.extend_from_slice(&Self::encode_sync());
        self.stream.write_all(&buf).await.expect("send parse+sync");
        match self.read_until_rfq().await {
            Ok((_, rfq)) => Ok(rfq),
            Err((_, err, rfq)) => Err((err, rfq)),
        }
    }

    async fn bind_exec_sync(
        &mut self,
        stmt_name: &str,
    ) -> Result<(Vec<(u8, Vec<u8>)>, u8), (Vec<u8>, u8)> {
        let mut buf = Vec::new();
        buf.extend_from_slice(&Self::encode_bind("", stmt_name));
        buf.extend_from_slice(&Self::encode_execute(""));
        buf.extend_from_slice(&Self::encode_sync());
        self.stream
            .write_all(&buf)
            .await
            .expect("send bind+exec+sync");
        match self.read_until_rfq().await {
            Ok((msgs, rfq)) => Ok((msgs, rfq)),
            Err((_, err, rfq)) => Err((err, rfq)),
        }
    }
}

fn error_message(body: &[u8]) -> Option<String> {
    let mut rest = body;
    while let Some((&code, tail)) = rest.split_first() {
        if code == 0 {
            break;
        }
        let end = tail.iter().position(|b| *b == 0).unwrap_or(tail.len());
        if code == b'M' {
            return Some(String::from_utf8_lossy(&tail[..end]).into_owned());
        }
        rest = tail.get(end + 1..).unwrap_or_default();
    }
    None
}

async fn setup_kv(server: &TestServer, name: &str) {
    server
        .exec(&format!(
            "CREATE COLLECTION {name} (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')"
        ))
        .await
        .expect("create collection");
}

// ── #544: AND CHAIN / AND NO CHAIN ──────────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn and_chain_commits_and_rolls_back_aliases_simple_and_extended() {
    let server = TestServer::start().await;
    setup_kv(&server, "tc_544").await;

    let mut conn = WireClient::connect(server.pg_port, "nodedb", "default").await;

    // Outside a transaction block, all four AND CHAIN forms return 25P01 and stay Idle.
    for (sql, prefix) in [
        ("COMMIT AND CHAIN", "COMMIT AND CHAIN"),
        ("COMMIT WORK AND CHAIN", "COMMIT AND CHAIN"),
        ("END AND CHAIN", "COMMIT AND CHAIN"),
        ("END TRANSACTION AND CHAIN", "COMMIT AND CHAIN"),
        ("ROLLBACK AND CHAIN", "ROLLBACK AND CHAIN"),
        ("ROLLBACK TRANSACTION AND CHAIN", "ROLLBACK AND CHAIN"),
        ("ABORT AND CHAIN", "ROLLBACK AND CHAIN"),
        ("ABORT WORK AND CHAIN", "ROLLBACK AND CHAIN"),
    ] {
        let (_, err, rfq) = conn.simple_err(sql).await;
        assert_eq!(error_sqlstate(&err).as_deref(), Some("25P01"), "{sql}");
        assert_eq!(
            error_message(&err).as_deref(),
            Some(format!("{prefix} can only be used in transaction blocks").as_str()),
            "{sql}"
        );
        assert_eq!(rfq, b'I', "{sql} outside block stays idle");

        let (ext_err, ext_rfq) = conn
            .extended_one(sql)
            .await
            .expect_err("extended AND CHAIN outside block must fail");
        assert_eq!(error_sqlstate(&ext_err).as_deref(), Some("25P01"), "{sql}");
        assert_eq!(ext_rfq, b'I', "extended {sql} outside block stays idle");
    }

    // Simple COMMIT/END AND CHAIN commits prior writes and keeps the session in InBlock ('T').
    let (_, rfq) = conn.simple_ok("BEGIN").await;
    assert_eq!(rfq, b'T');
    let (_, rfq) = conn
        .simple_ok("INSERT INTO tc_544 (id, n) VALUES ('c1', 1)")
        .await;
    assert_eq!(rfq, b'T');
    let (msgs, rfq) = conn.simple_ok("COMMIT AND CHAIN").await;
    assert_eq!(command_tags(&msgs), vec!["COMMIT"]);
    assert_eq!(rfq, b'T');

    // Chained block holds its own write uncommitted until END AND CHAIN commits it.
    let (_, rfq) = conn
        .simple_ok("INSERT INTO tc_544 (id, n) VALUES ('c2', 2)")
        .await;
    assert_eq!(rfq, b'T');
    let (msgs, rfq) = conn.simple_ok("END WORK AND CHAIN").await;
    assert_eq!(command_tags(&msgs), vec!["COMMIT"]);
    assert_eq!(rfq, b'T');

    // Write in the third block, then ROLLBACK AND CHAIN discards it and opens block #4.
    let (_, rfq) = conn
        .simple_ok("INSERT INTO tc_544 (id, n) VALUES ('r1', 3)")
        .await;
    assert_eq!(rfq, b'T');
    let (msgs, rfq) = conn.simple_ok("ROLLBACK AND CHAIN").await;
    assert_eq!(command_tags(&msgs), vec!["ROLLBACK"]);
    assert_eq!(rfq, b'T');

    // ABORT AND CHAIN discards its write and starts a usable block; COMMIT AND NO CHAIN ends in Idle.
    let (_, rfq) = conn
        .simple_ok("INSERT INTO tc_544 (id, n) VALUES ('r2', 4)")
        .await;
    assert_eq!(rfq, b'T');
    let (msgs, rfq) = conn.simple_ok("ABORT TRANSACTION AND CHAIN").await;
    assert_eq!(command_tags(&msgs), vec!["ROLLBACK"]);
    assert_eq!(rfq, b'T');

    let (_, rfq) = conn
        .simple_ok("INSERT INTO tc_544 (id, n) VALUES ('c3', 5)")
        .await;
    assert_eq!(rfq, b'T');
    let (msgs, rfq) = conn.simple_ok("COMMIT AND NO CHAIN").await;
    assert_eq!(command_tags(&msgs), vec!["COMMIT"]);
    assert_eq!(rfq, b'I');

    // Extended protocol AND CHAIN + ROLLBACK AND NO CHAIN.
    let (_, rfq) = conn.extended_one("BEGIN").await.expect("ext begin");
    assert_eq!(rfq, b'T');
    let (_, rfq) = conn
        .extended_one("INSERT INTO tc_544 (id, n) VALUES ('ext1', 10)")
        .await
        .expect("ext insert 1");
    assert_eq!(rfq, b'T');
    let (msgs, rfq) = conn
        .extended_one("COMMIT TRANSACTION AND CHAIN")
        .await
        .expect("ext commit chain");
    assert_eq!(command_tags(&msgs), vec!["COMMIT"]);
    assert_eq!(rfq, b'T');

    let (_, rfq) = conn
        .extended_one("INSERT INTO tc_544 (id, n) VALUES ('ext_discard', 11)")
        .await
        .expect("ext insert 2");
    assert_eq!(rfq, b'T');
    let (msgs, rfq) = conn
        .extended_one("ROLLBACK AND NO CHAIN")
        .await
        .expect("ext rollback no chain");
    assert_eq!(command_tags(&msgs), vec!["ROLLBACK"]);
    assert_eq!(rfq, b'I');

    let rows = server
        .query_text("SELECT id FROM tc_544 ORDER BY id")
        .await
        .expect("read committed rows");
    assert_eq!(rows, vec!["c1", "c2", "c3", "ext1"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn and_chain_preserves_access_mode_and_handles_failed_blocks() {
    let server = TestServer::start().await;
    setup_kv(&server, "tc_ro_544").await;

    let mut conn = WireClient::connect(server.pg_port, "nodedb", "default").await;

    // READ ONLY preserved across COMMIT AND CHAIN and ROLLBACK AND CHAIN.
    let (_, rfq) = conn.simple_ok("BEGIN READ ONLY").await;
    assert_eq!(rfq, b'T');
    let (msgs, rfq) = conn.simple_ok("COMMIT AND CHAIN").await;
    assert_eq!(command_tags(&msgs), vec!["COMMIT"]);
    assert_eq!(rfq, b'T');

    let rows = server.query_text("SELECT id FROM tc_ro_544").await.unwrap();
    assert!(rows.is_empty());

    // Chained transaction is still READ ONLY: a write fails with 25006 -> Failed ('E').
    let (_, err, rfq) = conn
        .simple_err("INSERT INTO tc_ro_544 (id, n) VALUES ('ro_fail', 1)")
        .await;
    assert_eq!(error_sqlstate(&err).as_deref(), Some("25006"));
    assert_eq!(rfq, b'E');

    // COMMIT AND CHAIN on an aborted block emits tag ROLLBACK and chains a usable READ ONLY block!
    let (msgs, rfq) = conn.simple_ok("COMMIT AND CHAIN").await;
    assert_eq!(command_tags(&msgs), vec!["ROLLBACK"]);
    assert_eq!(rfq, b'T');

    let (_, err, rfq) = conn
        .simple_err("INSERT INTO tc_ro_544 (id, n) VALUES ('ro_fail_2', 2)")
        .await;
    assert_eq!(error_sqlstate(&err).as_deref(), Some("25006"));
    assert_eq!(rfq, b'E');

    let (msgs, rfq) = conn.simple_ok("ROLLBACK AND CHAIN").await;
    assert_eq!(command_tags(&msgs), vec!["ROLLBACK"]);
    assert_eq!(rfq, b'T');

    let (_, err, rfq) = conn
        .simple_err("INSERT INTO tc_ro_544 (id, n) VALUES ('ro_fail_3', 3)")
        .await;
    assert_eq!(error_sqlstate(&err).as_deref(), Some("25006"));
    assert_eq!(rfq, b'E');

    let (msgs, rfq) = conn.simple_ok("ROLLBACK").await;
    assert_eq!(command_tags(&msgs), vec!["ROLLBACK"]);
    assert_eq!(rfq, b'I');

    // Explicit BEGIN READ WRITE overrides default_transaction_read_only = on and stays RW across AND CHAIN.
    conn.simple_ok("SET default_transaction_read_only = on")
        .await;
    let (_, rfq) = conn.simple_ok("BEGIN READ WRITE").await;
    assert_eq!(rfq, b'T');
    let (_, rfq) = conn
        .simple_ok("INSERT INTO tc_ro_544 (id, n) VALUES ('rw1', 1)")
        .await;
    assert_eq!(rfq, b'T');
    let (_, rfq) = conn.simple_ok("COMMIT AND CHAIN").await;
    assert_eq!(rfq, b'T');
    let (_, rfq) = conn
        .simple_ok("INSERT INTO tc_ro_544 (id, n) VALUES ('rw2', 2)")
        .await;
    assert_eq!(rfq, b'T');
    let (_, rfq) = conn.simple_ok("COMMIT").await;
    assert_eq!(rfq, b'I');

    let rows = server
        .query_text("SELECT id FROM tc_ro_544 ORDER BY id")
        .await
        .expect("rw rows committed");
    assert_eq!(rows, vec!["rw1", "rw2"]);
}

// ── #545: ReadyForQuery status byte across simple & extended protocols ──

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ready_for_query_tracks_idle_transaction_error_and_savepoint_rescue() {
    let server = TestServer::start().await;
    setup_kv(&server, "rfq_545").await;

    let mut conn = WireClient::connect(server.pg_port, "nodedb", "default").await;

    // Simple query path: I -> T -> T -> E -> E -> T (ROLLBACK TO) -> T -> I
    let (_, rfq) = conn.simple_ok("SELECT 1").await;
    assert_eq!(rfq, b'I');

    let (_, rfq) = conn.simple_ok("START TRANSACTION").await;
    assert_eq!(rfq, b'T');

    let (_, rfq) = conn
        .simple_ok("INSERT INTO rfq_545 (id, n) VALUES ('s1_row', 1)")
        .await;
    assert_eq!(rfq, b'T');

    let (_, rfq) = conn.simple_ok("SAVEPOINT sp1").await;
    assert_eq!(rfq, b'T');

    let (_, err, rfq) = conn.simple_err("SELECT * FROM missing_rfq_545").await;
    assert_eq!(error_sqlstate(&err).as_deref(), Some("42P01"));
    assert_eq!(rfq, b'E');

    let (_, err, rfq) = conn.simple_err("SELECT 1").await;
    assert_eq!(error_sqlstate(&err).as_deref(), Some("25P02"));
    assert_eq!(rfq, b'E');

    let (msgs, rfq) = conn.simple_ok("ROLLBACK TO SAVEPOINT sp1").await;
    assert_eq!(command_tags(&msgs), vec!["ROLLBACK"]);
    assert_eq!(rfq, b'T', "ROLLBACK TO SAVEPOINT must restore 'T'");

    let (_, rfq) = conn
        .simple_ok("INSERT INTO rfq_545 (id, n) VALUES ('s2_row', 2)")
        .await;
    assert_eq!(rfq, b'T');

    let (_, rfq) = conn.simple_ok("COMMIT").await;
    assert_eq!(rfq, b'I');

    // Simple multi-statement batches:
    let (_, rfq) = conn
        .simple_ok("BEGIN; INSERT INTO rfq_545 (id, n) VALUES ('batch_ok', 3)")
        .await;
    assert_eq!(rfq, b'T');
    let (_, err, rfq) = conn.simple_err("SELECT * FROM missing_rfq_545").await;
    assert_eq!(error_sqlstate(&err).as_deref(), Some("42P01"));
    assert_eq!(rfq, b'E');
    let (msgs, rfq) = conn.simple_ok("COMMIT").await;
    assert_eq!(command_tags(&msgs), vec!["ROLLBACK"]);
    assert_eq!(rfq, b'I');

    let (earlier, err, rfq) = conn
        .simple_err("BEGIN; INSERT INTO rfq_545 (id, n) VALUES ('batch_fail', 4); SELECT * FROM missing_rfq_545")
        .await;
    assert_eq!(command_tags(&earlier), vec!["BEGIN", "INSERT 0 1"]);
    assert_eq!(error_sqlstate(&err).as_deref(), Some("42P01"));
    assert_eq!(rfq, b'E');
    let (_, rfq) = conn.simple_ok("ROLLBACK").await;
    assert_eq!(rfq, b'I');

    // Idle multi-statement implicit block rolls back on error and reports 'I'.
    let (earlier, err, rfq) = conn
        .simple_err("INSERT INTO rfq_545 (id, n) VALUES ('implicit_fail', 5); SELECT * FROM missing_rfq_545")
        .await;
    assert_eq!(command_tags(&earlier), vec!["INSERT 0 1"]);
    assert_eq!(error_sqlstate(&err).as_deref(), Some("42P01"));
    assert_eq!(rfq, b'I');

    // Extended query protocol: Parse/Bind/Execute/Sync tracks I / T / E / E -> T / T -> T / T -> I.
    let (_, rfq) = conn.extended_one("SELECT 1").await.expect("ext idle");
    assert_eq!(rfq, b'I');

    let (_, rfq) = conn.extended_one("BEGIN").await.expect("ext begin");
    assert_eq!(rfq, b'T');

    let (_, rfq) = conn
        .extended_one("INSERT INTO rfq_545 (id, n) VALUES ('ext_keep', 20)")
        .await
        .expect("ext insert");
    assert_eq!(rfq, b'T');

    let (_, rfq) = conn
        .extended_one("SAVEPOINT sp_ext")
        .await
        .expect("ext savepoint");
    assert_eq!(rfq, b'T');

    // Parse-time failure inside a transaction block puts Sync ReadyForQuery at 'E'.
    let (err, rfq) = conn
        .extended_one("SELECT * FROM missing_rfq_545")
        .await
        .expect_err("ext missing table must fail");
    assert_eq!(error_sqlstate(&err).as_deref(), Some("42P01"));
    assert_eq!(rfq, b'E');

    let (err, rfq) = conn
        .extended_one("SELECT 1")
        .await
        .expect_err("ext in aborted block must return 25P02");
    assert_eq!(error_sqlstate(&err).as_deref(), Some("25P02"));
    assert_eq!(rfq, b'E');

    let (msgs, rfq) = conn
        .extended_one("ROLLBACK TO SAVEPOINT sp_ext")
        .await
        .expect("ext rollback to savepoint");
    assert_eq!(command_tags(&msgs), vec!["ROLLBACK"]);
    assert_eq!(rfq, b'T', "extended ROLLBACK TO SAVEPOINT must restore 'T'");

    let (_, rfq) = conn
        .extended_one("COMMIT AND CHAIN")
        .await
        .expect("ext commit and chain");
    assert_eq!(rfq, b'T');

    // Execute-time refusal inside block (DISCARD ALL -> 25001) sets 'E', ROLLBACK returns 'I'.
    let (err, rfq) = conn
        .extended_one("DISCARD ALL")
        .await
        .expect_err("DISCARD ALL inside extended block must fail 25001");
    assert_eq!(error_sqlstate(&err).as_deref(), Some("25001"));
    assert_eq!(rfq, b'E');

    let (_, rfq) = conn.extended_one("ROLLBACK").await.expect("ext rollback");
    assert_eq!(rfq, b'I');

    let rows = server
        .query_text("SELECT id FROM rfq_545 ORDER BY id")
        .await
        .expect("read final committed rows");
    assert_eq!(rows, vec!["ext_keep", "s1_row", "s2_row"]);
}

// ── #546: DISCARD ALL / PLANS / SEQUENCES / TEMP under password & trust auth ──

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn discard_all_preserves_password_auth_database_and_registry_and_resets_session() {
    let server = TestServer::start_password().await;

    server
        .exec("CREATE USER u2 WITH PASSWORD 'u2-password-1' ROLE readwrite")
        .await
        .expect("create non-superuser");
    server.exec("CREATE DATABASE d2").await.expect("create d2");
    server
        .exec("GRANT ALL ON DATABASE d2 TO u2")
        .await
        .expect("grant d2 to u2");
    setup_kv(&server, "rb").await;

    {
        let (su_d2, su_d2_conn) = server
            .connect_as_database("nodedb", "nodedb", "d2")
            .await
            .expect("superuser connect to d2");
        su_d2
            .simple_query(
                "CREATE COLLECTION rb (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
            )
            .await
            .expect("create rb in d2");
        su_d2
            .simple_query(
                "CREATE COLLECTION only_d2 (id TEXT PRIMARY KEY) WITH (engine='document_strict')",
            )
            .await
            .expect("create only_d2 in d2");
        drop(su_d2);
        su_d2_conn.abort();
    }

    // 1. Superuser connected to d2 under password auth:
    //    - same-message statements after DISCARD ALL stay in d2
    //    - subsequent messages do NOT get FATAL 28000
    //    - parameters + SQL PREPARE + extended prepared statements reset
    let (su_d2, su_d2_conn) = server
        .connect_as_database("nodedb", "nodedb", "d2")
        .await
        .expect("connect su to d2");

    su_d2
        .simple_query("SET application_name = 'before_discard'")
        .await
        .expect("set application_name");
    su_d2
        .simple_query("PREPARE sql_p AS SELECT 1")
        .await
        .expect("sql prepare");
    let wire_stmt = su_d2
        .prepare("SELECT id FROM rb ORDER BY id")
        .await
        .expect("wire prepare");

    let batch_msgs = su_d2
        .simple_query(
            "/* comment */ DISCARD  ALL; INSERT INTO rb (id, n) VALUES ('meant_for_d2', 7); SELECT count(*) FROM only_d2",
        )
        .await
        .expect("DISCARD ALL followed by d2 writes in one message");
    assert!(
        batch_msgs
            .iter()
            .any(|m| matches!(m, SimpleQueryMessage::Row(r) if r.get(0) == Some("0"))),
        "only_d2 count must resolve in d2"
    );

    let app_name = su_d2
        .simple_query("SHOW application_name")
        .await
        .expect("query after DISCARD ALL must succeed without FATAL 28000");
    assert!(
        app_name
            .iter()
            .any(|m| matches!(m, SimpleQueryMessage::Row(r) if r.get(0) == Some(""))),
        "application_name must reset to empty string after DISCARD ALL"
    );

    let rb_rows = su_d2
        .simple_query("SELECT id FROM rb")
        .await
        .expect("select rb in d2");
    assert!(
        rb_rows
            .iter()
            .any(|m| matches!(m, SimpleQueryMessage::Row(r) if r.get(0) == Some("meant_for_d2"))),
        "meant_for_d2 must land in d2"
    );

    // SQL-level PREPARE and wire-level Parse prepared statements were both cleared.
    let err = su_d2
        .simple_query("EXECUTE sql_p")
        .await
        .expect_err("EXECUTE after DISCARD ALL must fail");
    assert_eq!(err.as_db_error().map(|d| d.code().code()), Some("26000"));
    assert!(
        su_d2.query(&wire_stmt, &[]).await.is_err(),
        "wire-prepared statement must be invalidated by DISCARD ALL"
    );

    // Extended protocol DISCARD ALL preserves auth and database binding too.
    su_d2
        .simple_query("SET application_name = 'ext_before'")
        .await
        .expect("set before ext discard");
    su_d2
        .execute("  /* ext */ DISCARD\tALL ", &[])
        .await
        .expect("extended DISCARD ALL must succeed");
    let app_after_ext = su_d2
        .simple_query("SHOW application_name")
        .await
        .expect("SHOW application_name after ext DISCARD ALL");
    assert!(
        app_after_ext
            .iter()
            .any(|m| matches!(m, SimpleQueryMessage::Row(r) if r.get(0) == Some(""))),
        "application_name must reset after extended DISCARD ALL"
    );
    let count_d2 = su_d2
        .query_one("SELECT count(*) FROM rb WHERE id = 'meant_for_d2'", &[])
        .await
        .expect("extended query stays in d2");
    assert_eq!(count_d2.get::<_, i64>(0), 1);

    drop(su_d2);
    su_d2_conn.abort();

    // `default` database must not have received `meant_for_d2`.
    let default_rows = server
        .query_text("SELECT id FROM rb")
        .await
        .expect("query default rb");
    assert!(
        default_rows.is_empty(),
        "DISCARD ALL in d2 leaked write to default: {default_rows:?}"
    );

    // 2. Non-superuser under password auth survives DISCARD ALL and keeps SHOW SESSIONS row.
    let (u2_client, u2_conn) = server
        .connect_as_database("u2", "u2-password-1", "d2")
        .await
        .expect("u2 connect to d2");
    u2_client
        .simple_query("DISCARD ALL")
        .await
        .expect("u2 simple DISCARD ALL");
    let u2_alive = u2_client
        .query_one("SELECT count(*) FROM only_d2", &[])
        .await
        .expect("u2 must stay authenticated in d2 after DISCARD ALL");
    assert_eq!(u2_alive.get::<_, i64>(0), 0);

    let sessions = server
        .query_named_rows("SHOW SESSIONS")
        .await
        .expect("SHOW SESSIONS");
    let u2_sid = sessions
        .iter()
        .find(|row| {
            row.get("db_user").map(String::as_str) == Some("u2")
                && row.get("protocol").map(String::as_str) == Some("pgwire")
        })
        .and_then(|row| row.get("session_id").cloned())
        .expect("u2 session must remain in SHOW SESSIONS after DISCARD ALL");

    server
        .exec(&format!("KILL SESSION '{u2_sid}'"))
        .await
        .expect("KILL SESSION must find u2 session after DISCARD ALL");

    drop(u2_client);
    u2_conn.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn discard_inside_txn_refuses_25001_without_rollback_and_targeted_forms_work() {
    let server = TestServer::start().await;
    setup_kv(&server, "dq_546").await;
    server
        .exec("CREATE SEQUENCE seq_546 START 1 INCREMENT 1")
        .await
        .expect("create sequence");

    let mut conn = WireClient::connect(server.pg_port, "nodedb", "default").await;

    // DISCARD ALL inside InBlock returns 25001, transitions to 'E', and keeps writes + parameters.
    conn.simple_ok("SET application_name = 'keep_on_err'").await;
    let (_, rfq) = conn.simple_ok("BEGIN").await;
    assert_eq!(rfq, b'T');
    let (_, rfq) = conn
        .simple_ok("INSERT INTO dq_546 (id, n) VALUES ('a', 1)")
        .await;
    assert_eq!(rfq, b'T');
    let (_, rfq) = conn.simple_ok("SAVEPOINT sp1").await;
    assert_eq!(rfq, b'T');

    let (_, err, rfq) = conn.simple_err("DISCARD ALL").await;
    assert_eq!(error_sqlstate(&err).as_deref(), Some("25001"));
    assert_eq!(
        error_message(&err).as_deref(),
        Some("DISCARD ALL cannot run inside a transaction block")
    );
    assert_eq!(rfq, b'E');

    // Subsequent DISCARD ALL while in Failed returns 25P02.
    let (_, err, rfq) = conn.simple_err("DISCARD ALL").await;
    assert_eq!(error_sqlstate(&err).as_deref(), Some("25P02"));
    assert_eq!(rfq, b'E');

    // Rescuing via savepoint + committing proves DISCARD ALL did NOT roll back the transaction.
    let (_, rfq) = conn.simple_ok("ROLLBACK TO SAVEPOINT sp1").await;
    assert_eq!(rfq, b'T');
    let (_, rfq) = conn.simple_ok("COMMIT").await;
    assert_eq!(rfq, b'I');

    let rows = server
        .query_text("SELECT id FROM dq_546")
        .await
        .expect("read committed row");
    assert_eq!(rows, vec!["a"]);

    let (msgs, _) = conn.simple_ok("SHOW application_name").await;
    assert!(
        msgs.iter().any(
            |(tag, body)| *tag == b'D' && String::from_utf8_lossy(body).contains("keep_on_err")
        ),
        "rejected DISCARD ALL must not reset application_name"
    );

    // Raw extended-protocol prepared statement eviction + targeted DISCARD PLANS/SEQUENCES/TEMP.
    let rfq = conn
        .parse_sync("named_stmt", "SELECT 1")
        .await
        .expect("parse named_stmt");
    assert_eq!(rfq, b'I');
    let (msgs, rfq) = conn.simple_ok("/* clean */ DISCARD  ALL").await;
    assert_eq!(command_tags(&msgs), vec!["DISCARD ALL"]);
    assert_eq!(rfq, b'I');
    let (_, rfq) = conn
        .bind_exec_sync("named_stmt")
        .await
        .expect_err("named_stmt must be removed from PortalStore by DISCARD ALL");
    assert_eq!(rfq, b'I');

    let (msgs, rfq) = conn.simple_ok("DISCARD PLANS").await;
    assert_eq!(command_tags(&msgs), vec!["DISCARD PLANS"]);
    assert_eq!(rfq, b'I');

    conn.simple_ok("SELECT nextval('seq_546')").await;
    conn.simple_ok("SELECT currval('seq_546')").await;
    let (msgs, rfq) = conn.simple_ok("DISCARD SEQUENCES").await;
    assert_eq!(command_tags(&msgs), vec!["DISCARD SEQUENCES"]);
    assert_eq!(rfq, b'I');
    let (_, err, rfq) = conn.simple_err("SELECT currval('seq_546')").await;
    assert_eq!(error_sqlstate(&err).as_deref(), Some("55000"));
    assert_eq!(rfq, b'I');

    conn.simple_ok("CREATE TEMP TABLE tmp_546 (x INT)").await;
    let (_, _, _) = conn.simple_err("CREATE TEMP TABLE tmp_546 (y INT)").await;
    let (msgs, rfq) = conn
        .extended_one("DISCARD TEMPORARY")
        .await
        .expect("ext DISCARD TEMPORARY");
    assert_eq!(command_tags(&msgs), vec!["DISCARD TEMP"]);
    assert_eq!(rfq, b'I');
    conn.simple_ok("CREATE TEMP TABLE tmp_546 (z INT)").await;
}
