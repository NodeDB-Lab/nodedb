// SPDX-License-Identifier: BUSL-1.1

//! Wire regression coverage for issue #553:
//! Named prepared statements must never serve stale cached `RowDescription` or
//! stale catalog metadata after `ALTER TABLE ADD COLUMN`, `ALTER TABLE DROP
//! COLUMN`, `DROP COLLECTION PURGE; CREATE COLLECTION ...`, or `DROP COLLECTION`
//! across `document_strict`, `columnar`, `kv`, and `document_schemaless`.

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_postgres::types::Type;

use crate::harness::TestServer;
use crate::harness::raw_pgwire::{command_tags, error_sqlstate};

const PROTOCOL_V3: i32 = 196_608;

struct DdlWireClient {
    stream: TcpStream,
}

#[derive(Debug)]
struct PipelineReply {
    row_descs: Vec<Vec<(String, u32)>>,
    rows: Vec<Vec<Option<String>>>,
    tags: Vec<String>,
}

impl DdlWireClient {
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

    fn encode_bind(portal: &str, stmt: &str, params: &[Option<&str>]) -> Vec<u8> {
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
        body.extend_from_slice(&0i16.to_be_bytes());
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

    async fn read_until_rfq(&mut self) -> Result<Vec<(u8, Vec<u8>)>, (String, String)> {
        let mut msgs = Vec::new();
        let mut err = None;
        loop {
            let (tag, body) = self.read_msg().await;
            match tag {
                b'Z' => break,
                b'E' => {
                    let s = error_sqlstate(&body).unwrap_or_default();
                    let m = error_msg(&body).unwrap_or_default();
                    err.get_or_insert((s, m));
                }
                _ => msgs.push((tag, body)),
            }
        }
        match err {
            Some(e) => Err(e),
            None => Ok(msgs),
        }
    }

    async fn parse(&mut self, stmt: &str, sql: &str, describe_stmt: bool) -> PipelineReply {
        let mut wire = Self::encode_parse(stmt, sql);
        if describe_stmt {
            wire.extend_from_slice(&Self::encode_describe(b'S', stmt));
        }
        Self::push_frame(&mut wire, b'S', &[]);
        self.stream.write_all(&wire).await.expect("send parse");
        decode_reply(&self.read_until_rfq().await.expect("parse succeeded"))
    }

    async fn bind_exec(
        &mut self,
        stmt: &str,
        params: &[Option<&str>],
        describe_portal: bool,
    ) -> Result<PipelineReply, (String, String)> {
        let mut wire = Self::encode_bind("", stmt, params);
        if describe_portal {
            wire.extend_from_slice(&Self::encode_describe(b'P', ""));
        }
        wire.extend_from_slice(&Self::encode_execute(""));
        Self::push_frame(&mut wire, b'S', &[]);
        self.stream.write_all(&wire).await.expect("send bind+exec");
        self.read_until_rfq().await.map(|m| decode_reply(&m))
    }
}

fn error_msg(body: &[u8]) -> Option<String> {
    let mut rest = body;
    while let Some((&code, tail)) = rest.split_first() {
        if code == 0 {
            break;
        }
        let end = tail.iter().position(|b| *b == 0).unwrap_or(tail.len());
        if code == b'M' {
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

fn decode_reply(msgs: &[(u8, Vec<u8>)]) -> PipelineReply {
    let mut row_descs = Vec::new();
    let mut rows = Vec::new();
    for (tag, body) in msgs {
        match *tag {
            b'T' => row_descs.push(decode_row_desc(body)),
            b'D' => rows.push(decode_data_row(body)),
            _ => {}
        }
    }
    PipelineReply {
        row_descs,
        rows,
        tags: command_tags(msgs),
    }
}

fn cols_names_oids(cols: &[(&str, Type)]) -> Vec<(String, u32)> {
    cols.iter()
        .map(|(n, t)| ((*n).to_owned(), t.oid()))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn named_prepared_rebinds_after_alter_and_drop_recreate_without_describe_statement() {
    let srv = TestServer::start().await;
    let mut conn = DdlWireClient::connect(srv.pg_port).await;

    for (idx, engine) in ["document_strict", "columnar", "kv"]
        .into_iter()
        .enumerate()
    {
        let tbl = format!("st_{idx}");
        let stmt = format!("sel_star_{idx}");
        srv.exec(&format!(
            "CREATE COLLECTION {tbl} (id TEXT PRIMARY KEY, n INT) WITH (engine='{engine}')"
        ))
        .await
        .expect("create");
        srv.exec(&format!("INSERT INTO {tbl} (id, n) VALUES ('a', 10)"))
            .await
            .expect("insert");

        // Emulate psql `\parse`: Parse without Describe('S').
        conn.parse(&stmt, &format!("SELECT * FROM {tbl} WHERE id = $1"), false)
            .await;

        let before = conn
            .bind_exec(&stmt, &[Some("a")], true)
            .await
            .expect("initial bind+exec");
        assert_eq!(
            before.row_descs[0],
            cols_names_oids(&[("id", Type::TEXT), ("n", Type::INT4)]),
            "{engine}"
        );
        assert_eq!(before.rows, vec![vec![Some("a".into()), Some("10".into())]]);

        // ALTER TABLE ADD COLUMN extra TEXT must refresh Describe('P') & Execute.
        srv.exec(&format!("ALTER TABLE {tbl} ADD COLUMN extra TEXT"))
            .await
            .expect("alter add");
        srv.exec(&format!(
            "UPDATE {tbl} SET extra = 'live_val' WHERE id = 'a'"
        ))
        .await
        .expect("update extra");

        let after_add = conn
            .bind_exec(&stmt, &[Some("a")], true)
            .await
            .expect("after ALTER ADD");
        assert_eq!(
            after_add.row_descs[0],
            cols_names_oids(&[("id", Type::TEXT), ("n", Type::INT4), ("extra", Type::TEXT)]),
            "{engine} ALTER ADD RowDescription"
        );
        assert_eq!(
            after_add.rows,
            vec![vec![
                Some("a".into()),
                Some("10".into()),
                Some("live_val".into())
            ]],
            "{engine} ALTER ADD row"
        );

        // Execute without Describe('P') also sees live schema (plan cache invalidated).
        let exec_only = conn
            .bind_exec(&stmt, &[Some("a")], false)
            .await
            .expect("exec only after ALTER ADD");
        assert_eq!(
            exec_only.rows,
            vec![vec![
                Some("a".into()),
                Some("10".into()),
                Some("live_val".into())
            ]],
            "{engine} exec only"
        );

        if engine == "document_strict" {
            srv.exec(&format!("ALTER TABLE {tbl} DROP COLUMN n"))
                .await
                .expect("alter drop col");
            let after_drop_col = conn
                .bind_exec(&stmt, &[Some("a")], true)
                .await
                .expect("after DROP COLUMN");
            assert_eq!(
                after_drop_col.row_descs[0],
                cols_names_oids(&[("id", Type::TEXT), ("extra", Type::TEXT)]),
                "{engine} DROP COLUMN RowDescription"
            );
            assert_eq!(
                after_drop_col.rows,
                vec![vec![Some("a".into()), Some("live_val".into())]],
                "{engine} DROP COLUMN row"
            );
        }

        // DROP + CREATE with replaced columns must not read old incarnation or stale columns.
        srv.exec(&format!("DROP COLLECTION {tbl} PURGE"))
            .await
            .expect("drop purge");
        srv.exec(&format!(
            "CREATE COLLECTION {tbl} (id TEXT PRIMARY KEY, label TEXT) WITH (engine='{engine}')"
        ))
        .await
        .expect("recreate");
        srv.exec(&format!(
            "INSERT INTO {tbl} (id, label) VALUES ('a', 'reborn')"
        ))
        .await
        .expect("insert");

        let after_recreate = conn
            .bind_exec(&stmt, &[Some("a")], true)
            .await
            .expect("after drop+recreate");
        assert_eq!(
            after_recreate.row_descs[0],
            cols_names_oids(&[("id", Type::TEXT), ("label", Type::TEXT)]),
            "{engine} DROP+CREATE RowDescription"
        );
        assert_eq!(
            after_recreate.rows,
            vec![vec![Some("a".into()), Some("reborn".into())]],
            "{engine}"
        );

        // DROP without recreate fails cleanly with 42P01.
        srv.exec(&format!("DROP COLLECTION {tbl} PURGE"))
            .await
            .expect("final drop");
        let (state, _) = conn
            .bind_exec(&stmt, &[Some("a")], true)
            .await
            .expect_err("dropped collection");
        assert_eq!(state, "42P01", "{engine} drop missing");
    }

    // Schemaless collection: ALTER ADD + DROP/CREATE with new fields.
    srv.exec("CREATE COLLECTION st_open")
        .await
        .expect("create st_open");
    srv.exec("INSERT INTO st_open (id, n) VALUES ('a', 1)")
        .await
        .expect("insert st_open");
    conn.parse("sel_open", "SELECT * FROM st_open WHERE id = $1", false)
        .await;
    let open1 = conn
        .bind_exec("sel_open", &[Some("a")], true)
        .await
        .expect("initial schemaless");
    assert_eq!(
        open1.row_descs[0],
        cols_names_oids(&[("id", Type::TEXT), ("n", Type::TEXT)])
    );

    srv.exec("ALTER TABLE st_open ADD COLUMN extra TEXT")
        .await
        .expect("alter st_open");
    srv.exec("UPDATE st_open SET extra = 'e' WHERE id = 'a'")
        .await
        .expect("update st_open");
    let open2 = conn
        .bind_exec("sel_open", &[Some("a")], true)
        .await
        .expect("schemaless after ALTER");
    assert_eq!(
        open2.row_descs[0],
        cols_names_oids(&[("id", Type::TEXT), ("extra", Type::TEXT), ("n", Type::TEXT)])
    );
    assert_eq!(
        open2.rows,
        vec![vec![Some("a".into()), Some("e".into()), Some("1".into())]]
    );

    srv.exec("DROP COLLECTION st_open PURGE")
        .await
        .expect("drop st_open");
    srv.exec("CREATE COLLECTION st_open")
        .await
        .expect("recreate st_open");
    srv.exec("INSERT INTO st_open (id, fresh) VALUES ('a', 'yes')")
        .await
        .expect("insert recreated");
    let open3 = conn
        .bind_exec("sel_open", &[Some("a")], true)
        .await
        .expect("schemaless after DROP+CREATE");
    assert_eq!(
        open3.row_descs[0],
        cols_names_oids(&[("id", Type::TEXT), ("fresh", Type::TEXT)])
    );
    assert_eq!(open3.rows, vec![vec![Some("a".into()), Some("yes".into())]]);
    assert_eq!(open3.tags, vec!["SELECT 1"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn described_statement_rejects_ddl_result_type_drift_with_0a000() {
    let srv = TestServer::start().await;
    let mut conn = DdlWireClient::connect(srv.pg_port).await;

    for (idx, engine) in ["document_strict", "columnar", "kv", "document_schemaless"]
        .into_iter()
        .enumerate()
    {
        let tbl = format!("fixed_{idx}");
        let stmt_name = format!("s_fixed_{idx}");
        let ddl = if engine == "document_schemaless" {
            format!("CREATE COLLECTION {tbl}")
        } else {
            format!("CREATE COLLECTION {tbl} (id TEXT PRIMARY KEY, n INT) WITH (engine='{engine}')")
        };
        srv.exec(&ddl).await.expect("create");
        srv.exec(&format!("INSERT INTO {tbl} (id, n) VALUES ('a', 1)"))
            .await
            .expect("insert");

        conn.parse(
            &stmt_name,
            &format!("SELECT * FROM {tbl} WHERE id = $1"),
            true,
        )
        .await;
        let ok_first = conn
            .bind_exec(&stmt_name, &[Some("a")], false)
            .await
            .expect("initial execute");
        assert_eq!(ok_first.rows.len(), 1);

        srv.exec(&format!("ALTER TABLE {tbl} ADD COLUMN extra TEXT"))
            .await
            .expect("alter add");
        let (state, msg) = conn
            .bind_exec(&stmt_name, &[Some("a")], true)
            .await
            .expect_err("ALTER drift");
        assert_eq!(state, "0A000", "{engine} ALTER: {msg}");
        assert!(
            msg.contains("cached plan must not change result type"),
            "{msg}"
        );

        let stmt2 = format!("s_recreate_{idx}");
        conn.parse(&stmt2, &format!("SELECT * FROM {tbl} WHERE id = $1"), true)
            .await;
        srv.exec(&format!("DROP COLLECTION {tbl} PURGE"))
            .await
            .expect("drop purge");
        let ddl2 = if engine == "document_schemaless" {
            format!("CREATE COLLECTION {tbl}")
        } else {
            format!(
                "CREATE COLLECTION {tbl} (id TEXT PRIMARY KEY, label TEXT) WITH (engine='{engine}')"
            )
        };
        srv.exec(&ddl2).await.expect("recreate");
        let (state2, msg2) = conn
            .bind_exec(&stmt2, &[Some("a")], false)
            .await
            .expect_err("DROP+CREATE drift");
        assert_eq!(state2, "0A000", "{engine} DROP+CREATE: {msg2}");
    }

    srv.exec(
        "CREATE COLLECTION tp_st (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
    )
    .await
    .expect("create");
    let prepared = srv
        .client
        .prepare("SELECT * FROM tp_st WHERE id = $1")
        .await
        .expect("prepare");
    srv.exec("ALTER TABLE tp_st ADD COLUMN extra TEXT")
        .await
        .expect("alter");
    let err = srv
        .client
        .query(&prepared, &[&"a"])
        .await
        .expect_err("prepared after ALTER must fail 0A000");
    let db = err.as_db_error().expect("DbError");
    assert_eq!(db.code().code(), "0A000");
    assert!(
        db.message()
            .contains("cached plan must not change result type")
    );
}
