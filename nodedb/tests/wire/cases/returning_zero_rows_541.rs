// SPDX-License-Identifier: BUSL-1.1

//! Regression tests for GitHub issue #541: zero-row `UPDATE ... RETURNING`
//! and `DELETE ... RETURNING` across document strict, document schemaless,
//! and vector collections over both simple and extended pgwire protocols.

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::harness::TestServer;
use crate::harness::raw_pgwire::{RawPgConn, command_tags, error_sqlstate};

const PROTOCOL_V3: i32 = 196_608;

/// Minimal raw PostgreSQL v3 wire connection supporting extended-query frames
/// (`Parse`, `Bind`, `Describe`, `Execute`, `Sync`) and returning every raw
/// backend frame before `ReadyForQuery`.
struct ExtendedPgConn {
    stream: TcpStream,
}

impl ExtendedPgConn {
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

        let mut conn = Self { stream };
        conn.stream.write_all(&startup).await.expect("send startup");
        loop {
            let (tag, body) = conn.read_message().await;
            match tag {
                b'Z' => break,
                b'E' => panic!("startup error: {}", String::from_utf8_lossy(&body)),
                _ => {}
            }
        }
        conn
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

    /// Run `Parse` + `Bind` + `Describe('P')` + `Execute` + `Sync`, matching
    /// psql `\bind` extended-query framing, and return every backend frame
    /// received before the terminating `ReadyForQuery`.
    async fn extended_query_portal_describe(
        &mut self,
        sql: &str,
        params: &[Option<&[u8]>],
    ) -> Vec<(u8, Vec<u8>)> {
        let mut out = Vec::new();
        // Parse: statement="", query=sql, param_oids=[0; params.len()]
        let mut parse_body = Vec::new();
        parse_body.push(0);
        parse_body.extend_from_slice(sql.as_bytes());
        parse_body.push(0);
        parse_body.extend_from_slice(&(params.len() as u16).to_be_bytes());
        for _ in params {
            parse_body.extend_from_slice(&0u32.to_be_bytes());
        }
        push_frontend_frame(&mut out, b'P', &parse_body);

        // Bind: portal="", statement="", all text param/result formats
        let mut bind_body = Vec::new();
        bind_body.push(0);
        bind_body.push(0);
        bind_body.extend_from_slice(&0u16.to_be_bytes());
        bind_body.extend_from_slice(&(params.len() as u16).to_be_bytes());
        for param in params {
            match param {
                Some(bytes) => {
                    bind_body.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                    bind_body.extend_from_slice(bytes);
                }
                None => bind_body.extend_from_slice(&(-1i32).to_be_bytes()),
            }
        }
        bind_body.extend_from_slice(&0i16.to_be_bytes());
        push_frontend_frame(&mut out, b'B', &bind_body);

        // Describe('P')
        push_frontend_frame(&mut out, b'D', b"P\0");
        // Execute("", max_rows=0)
        push_frontend_frame(&mut out, b'E', b"\0\0\0\0\0");
        // Sync
        push_frontend_frame(&mut out, b'S', &[]);

        self.stream
            .write_all(&out)
            .await
            .expect("send extended query sequence");

        let mut frames = Vec::new();
        loop {
            let (tag, body) = self.read_message().await;
            if tag == b'Z' {
                break;
            }
            frames.push((tag, body));
        }
        frames
    }
}

fn push_frontend_frame(buf: &mut Vec<u8>, tag: u8, body: &[u8]) {
    buf.push(tag);
    buf.extend_from_slice(&((4 + body.len()) as i32).to_be_bytes());
    buf.extend_from_slice(body);
}

fn row_description_columns(body: &[u8]) -> Vec<String> {
    let field_count = i16::from_be_bytes([body[0], body[1]]) as usize;
    let mut offset = 2;
    let mut names = Vec::with_capacity(field_count);
    for _ in 0..field_count {
        let end = body[offset..]
            .iter()
            .position(|&b| b == 0)
            .expect("column name nul");
        names.push(String::from_utf8_lossy(&body[offset..offset + end]).into_owned());
        offset += end + 1 + 18;
    }
    names
}

fn assert_zero_row_simple(
    messages: &[(u8, Vec<u8>)],
    sql: &str,
    expected_tag: &str,
    expected_cols: &[&str],
) {
    assert!(
        !messages.iter().any(|(t, _)| *t == b'E'),
        "unexpected ErrorResponse for '{sql}': {messages:?}"
    );
    assert!(
        !messages.iter().any(|(t, _)| *t == b'I'),
        "unexpected EmptyQueryResponse for '{sql}': {messages:?}"
    );
    let row_desc = messages
        .iter()
        .find(|(t, _)| *t == b'T')
        .unwrap_or_else(|| panic!("missing RowDescription for '{sql}': {messages:?}"));
    let cols = row_description_columns(&row_desc.1);
    let expected: Vec<String> = expected_cols.iter().map(|s| (*s).to_owned()).collect();
    assert_eq!(cols, expected, "RowDescription columns for '{sql}'");
    assert_eq!(
        messages.iter().filter(|(t, _)| *t == b'D').count(),
        0,
        "expected 0 DataRows for '{sql}'"
    );
    assert_eq!(
        command_tags(messages),
        vec![expected_tag.to_owned()],
        "CommandComplete tag for '{sql}'"
    );
}

fn assert_zero_row_extended(
    frames: &[(u8, Vec<u8>)],
    sql: &str,
    expected_tag: &str,
    expected_cols: &[&str],
) {
    assert!(
        !frames.iter().any(|(t, _)| *t == b'E'),
        "unexpected ErrorResponse in extended frames for '{sql}': {frames:?}"
    );
    assert!(
        !frames.iter().any(|(t, _)| *t == b'I'),
        "unexpected EmptyQueryResponse in extended frames for '{sql}': {frames:?}"
    );
    assert!(
        frames.iter().any(|(t, _)| *t == b'1'),
        "missing ParseComplete for '{sql}'"
    );
    assert!(
        frames.iter().any(|(t, _)| *t == b'2'),
        "missing BindComplete for '{sql}'"
    );
    let row_desc = frames.iter().find(|(t, _)| *t == b'T').unwrap_or_else(|| {
        panic!("missing RowDescription in extended frames for '{sql}': {frames:?}")
    });
    let cols = row_description_columns(&row_desc.1);
    let expected: Vec<String> = expected_cols.iter().map(|s| (*s).to_owned()).collect();
    assert_eq!(
        cols, expected,
        "extended RowDescription columns for '{sql}'"
    );
    assert_eq!(
        frames.iter().filter(|(t, _)| *t == b'D').count(),
        0,
        "expected 0 DataRows in extended frames for '{sql}'"
    );
    assert_eq!(
        command_tags(frames),
        vec![expected_tag.to_owned()],
        "extended CommandComplete tag for '{sql}'"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn document_strict_and_schemaless_zero_row_returning_simple_and_extended() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION rs (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')")
        .await
        .expect("create strict collection");
    server
        .exec("INSERT INTO rs (id, n) VALUES ('a', 1), ('b', 2)")
        .await
        .expect("seed strict rows");

    server
        .exec("CREATE COLLECTION rl")
        .await
        .expect("create schemaless collection");
    server
        .exec("INSERT INTO rl (id, n) VALUES ('a', 1)")
        .await
        .expect("seed schemaless row");

    let mut raw = RawPgConn::connect(server.pg_port, "nodedb", "default").await;
    let mut ext = ExtendedPgConn::connect(server.pg_port, "nodedb", "default").await;

    // 1. Document strict & schemaless point + predicate 0-row UPDATE/DELETE ... RETURNING.
    for coll in ["rs", "rl"] {
        let cases = [
            (
                format!("UPDATE {coll} SET n = 9 WHERE id = 'zz' RETURNING id, n"),
                "UPDATE 0",
                vec!["id", "n"],
            ),
            (
                format!("UPDATE {coll} SET n = 9 WHERE n > 1000 RETURNING id, n"),
                "UPDATE 0",
                vec!["id", "n"],
            ),
            (
                format!("DELETE FROM {coll} WHERE n > 1000 RETURNING id, n"),
                "DELETE 0",
                vec!["id", "n"],
            ),
            (
                format!("DELETE FROM {coll} WHERE id = 'zz' RETURNING id, n"),
                "DELETE 0",
                vec!["id", "n"],
            ),
            (
                format!("UPDATE {coll} SET n = 9 WHERE n > 1000 RETURNING id, n + 1 AS np1"),
                "UPDATE 0",
                vec!["id", "np1"],
            ),
        ];

        for (sql, tag, cols) in &cases {
            let simple_msgs = raw.simple_query(sql).await;
            assert_zero_row_simple(&simple_msgs, sql, tag, cols);

            let ext_frames = ext.extended_query_portal_describe(sql, &[]).await;
            assert_zero_row_extended(&ext_frames, sql, tag, cols);
        }

        // Extended protocol with bound $1 key.
        for (sql, tag) in [
            (
                format!("UPDATE {coll} SET n = 9 WHERE id = $1 RETURNING id, n"),
                "UPDATE 0",
            ),
            (
                format!("DELETE FROM {coll} WHERE id = $1 RETURNING id, n"),
                "DELETE 0",
            ),
        ] {
            let ext_frames = ext
                .extended_query_portal_describe(&sql, &[Some(b"zz")])
                .await;
            assert_zero_row_extended(&ext_frames, &sql, tag, &["id", "n"]);

            let stmt = server.client.prepare(&sql).await.expect("prepare bound");
            let rows = server
                .client
                .query(&stmt, &[&"zz"])
                .await
                .expect("execute bound 0-row returning");
            assert!(rows.is_empty(), "{sql} expected 0 rows");
        }
    }

    // 2. Strict RETURNING * with 0 rows answers declared columns on both protocols.
    for (sql, tag) in [
        (
            "UPDATE rs SET n = 9 WHERE id = 'zz' RETURNING *",
            "UPDATE 0",
        ),
        ("UPDATE rs SET n = 9 WHERE n > 1000 RETURNING *", "UPDATE 0"),
        ("DELETE FROM rs WHERE n > 1000 RETURNING *", "DELETE 0"),
    ] {
        let simple_msgs = raw.simple_query(sql).await;
        assert_zero_row_simple(&simple_msgs, sql, tag, &["id", "n"]);

        let ext_frames = ext.extended_query_portal_describe(sql, &[]).await;
        assert_zero_row_extended(&ext_frames, sql, tag, &["id", "n"]);
    }

    // 3. Connection stays usable and explicit-txn / multi-statement remain valid.
    let health = server
        .query_rows("SELECT 1 AS after_silent")
        .await
        .expect("follow-up SELECT 1");
    assert_eq!(health, vec![vec!["1".to_string()]]);

    let txn = raw
        .simple_query(
            "BEGIN; \
             UPDATE rs SET n = 9 WHERE id = 'zz' RETURNING id, n; \
             UPDATE rs SET n = 9 WHERE n > 1000 RETURNING id, n; \
             COMMIT",
        )
        .await;
    assert_eq!(
        command_tags(&txn),
        vec!["BEGIN", "UPDATE 0", "UPDATE 0", "COMMIT"]
    );

    let multi = raw
        .simple_query("UPDATE rs SET n = 9 WHERE n > 1000 RETURNING id, n; SELECT 1 AS one")
        .await;
    assert_eq!(command_tags(&multi), vec!["UPDATE 0", "SELECT 1"]);

    // 4. Matched point UPDATE still lands and returns the updated row.
    let matched = server
        .query_rows("UPDATE rs SET n = 5 WHERE id = 'a' RETURNING id, n")
        .await
        .expect("matched UPDATE RETURNING");
    assert_eq!(matched, vec![vec!["a".to_string(), "5".to_string()]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vector_zero_row_point_and_predicate_returning_simple_and_extended() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION rv (id STRING PRIMARY KEY, emb VECTOR(3), n INT) \
             WITH (engine='vector', vector_field='emb', dim=3)",
        )
        .await
        .expect("create vector collection");
    server
        .exec("INSERT INTO rv (id, emb, n) VALUES ('a', ARRAY[1.0, 0.0, 0.0], 1)")
        .await
        .expect("seed vector row");

    server
        .exec(
            "CREATE COLLECTION rv_pri (id STRING PRIMARY KEY, emb VECTOR(3), n INT) \
             WITH (engine='vector', primary='vector', vector_field='emb', dim=3)",
        )
        .await
        .expect("create primary=vector collection");
    server
        .exec("INSERT INTO rv_pri (id, emb, n) VALUES ('a', ARRAY[1.0, 0.0, 0.0], 1)")
        .await
        .expect("seed primary=vector row");

    let mut raw = RawPgConn::connect(server.pg_port, "nodedb", "default").await;
    let mut ext = ExtendedPgConn::connect(server.pg_port, "nodedb", "default").await;

    for coll in ["rv", "rv_pri"] {
        let cases = [
            (
                format!("UPDATE {coll} SET n = 9 WHERE id = 'zz' RETURNING id, n"),
                "UPDATE 0",
                vec!["id", "n"],
            ),
            (
                format!("DELETE FROM {coll} WHERE id = 'zz' RETURNING id, n"),
                "DELETE 0",
                vec!["id", "n"],
            ),
            (
                format!("UPDATE {coll} SET n = 9 WHERE id IN ('zz1', 'zz2') RETURNING id, n"),
                "UPDATE 0",
                vec!["id", "n"],
            ),
            (
                format!("DELETE FROM {coll} WHERE id IN ('zz1', 'zz2') RETURNING id, n"),
                "DELETE 0",
                vec!["id", "n"],
            ),
            (
                format!("UPDATE {coll} SET n = 9 WHERE id = 'zz' RETURNING id, n + 1 AS np1"),
                "UPDATE 0",
                vec!["id", "np1"],
            ),
            (
                format!("DELETE FROM {coll} WHERE id = 'zz' RETURNING id, n + 1 AS np1"),
                "DELETE 0",
                vec!["id", "np1"],
            ),
            (
                format!("UPDATE {coll} SET n = 9 WHERE n > 1000 RETURNING id, n"),
                "UPDATE 0",
                vec!["id", "n"],
            ),
            (
                format!("DELETE FROM {coll} WHERE n > 1000 RETURNING id, n"),
                "DELETE 0",
                vec!["id", "n"],
            ),
        ];

        for (sql, tag, cols) in &cases {
            let simple_msgs = raw.simple_query(sql).await;
            assert_zero_row_simple(&simple_msgs, sql, tag, cols);

            let ext_frames = ext.extended_query_portal_describe(sql, &[]).await;
            assert_zero_row_extended(&ext_frames, sql, tag, cols);
        }

        // Bound extended-protocol key on 0-row point UPDATE/DELETE ... RETURNING.
        for (sql, tag) in [
            (
                format!("UPDATE {coll} SET n = 9 WHERE id = $1 RETURNING id, n"),
                "UPDATE 0",
            ),
            (
                format!("DELETE FROM {coll} WHERE id = $1 RETURNING id, n"),
                "DELETE 0",
            ),
        ] {
            let ext_frames = ext
                .extended_query_portal_describe(&sql, &[Some(b"zz")])
                .await;
            assert_zero_row_extended(&ext_frames, &sql, tag, &["id", "n"]);
        }

        // Explicit-transaction refusal on vector RETURNING is preserved.
        let begin = raw.simple_query("BEGIN").await;
        assert_eq!(command_tags(&begin), vec!["BEGIN"]);
        let err = raw
            .try_simple_query(&format!(
                "UPDATE {coll} SET n = 9 WHERE id = 'zz' RETURNING id, n"
            ))
            .await
            .expect_err("explicit-txn RETURNING on vector must refuse");
        assert!(
            error_sqlstate(&err).is_some(),
            "explicit-txn refusal carries SQLSTATE"
        );
        let rb = raw.simple_query("ROLLBACK").await;
        assert_eq!(command_tags(&rb), vec!["ROLLBACK"]);

        // Matched point UPDATE and DELETE continue to return the affected row.
        let upd = server
            .query_rows(&format!(
                "UPDATE {coll} SET n = 7 WHERE id = 'a' RETURNING id, n"
            ))
            .await
            .expect("matched vector UPDATE RETURNING");
        assert_eq!(upd, vec![vec!["a".to_string(), "7".to_string()]]);

        let del = server
            .query_rows(&format!(
                "DELETE FROM {coll} WHERE id = 'a' RETURNING id, n"
            ))
            .await
            .expect("matched vector DELETE RETURNING");
        assert_eq!(del, vec![vec!["a".to_string(), "7".to_string()]]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn update_from_join_and_merge_zero_row_returning() {
    let server = TestServer::start().await;
    for name in ["uf_tgt", "uf_src"] {
        server
            .exec(&format!(
                "CREATE COLLECTION {name} (id TEXT PRIMARY KEY, n INT) \
                 WITH (engine='document_strict')"
            ))
            .await
            .expect("create join table");
    }
    server
        .exec("INSERT INTO uf_tgt (id, n) VALUES ('a', 1)")
        .await
        .expect("seed target");

    let mut raw = RawPgConn::connect(server.pg_port, "nodedb", "default").await;
    let mut ext = ExtendedPgConn::connect(server.pg_port, "nodedb", "default").await;

    // Empty source on UPDATE ... FROM ... RETURNING and MERGE ... RETURNING.
    for (sql, tag) in [
        (
            "UPDATE uf_tgt SET n = uf_src.n FROM uf_src WHERE uf_tgt.id = uf_src.id RETURNING id, n",
            "UPDATE 0",
        ),
        (
            "MERGE INTO uf_tgt t USING uf_src s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET n = s.n \
             RETURNING id, n",
            "MERGE 0",
        ),
    ] {
        let simple_msgs = raw.simple_query(sql).await;
        assert_zero_row_simple(&simple_msgs, sql, tag, &["id", "n"]);

        let ext_frames = ext.extended_query_portal_describe(sql, &[]).await;
        assert_zero_row_extended(&ext_frames, sql, tag, &["id", "n"]);
    }
}
