// SPDX-License-Identifier: BUSL-1.1

//! Regression tests for GitHub issue #540: `UPDATE ... RETURNING` and
//! `DELETE ... RETURNING` on `columnar` and `spatial` collections over simple
//! and extended pgwire, autocommit, explicit transactions, RLS/redaction, and
//! single-/multi-core execution.

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_postgres::SimpleQueryMessage;
use tokio_postgres::types::Type;

use crate::harness::TestServer;
use crate::harness::raw_pgwire::{RawPgConn, command_tags};

const PASSWORD: &str = "col-sp-ret-540-secret";
const PROTOCOL_V3: i32 = 196_608;

struct WireReply {
    cols: Vec<String>,
    rows: Vec<Vec<Option<String>>>,
    tags: Vec<String>,
}

struct ExtPgConn {
    stream: TcpStream,
}

impl ExtPgConn {
    async fn connect(port: u16, user: &str, database: &str) -> Self {
        let stream = TcpStream::connect(("127.0.0.1", port))
            .await
            .expect("connect");
        let mut params = format!("user\0{user}\0database\0{database}\0\0").into_bytes();
        let total = 8 + params.len();
        let mut startup = Vec::with_capacity(total);
        startup.extend_from_slice(&(total as i32).to_be_bytes());
        startup.extend_from_slice(&PROTOCOL_V3.to_be_bytes());
        startup.append(&mut params);
        let mut conn = Self { stream };
        conn.stream.write_all(&startup).await.expect("startup");
        loop {
            let (tag, body) = conn.read_msg().await;
            match tag {
                b'Z' => break,
                b'E' => panic!("startup error: {}", String::from_utf8_lossy(&body)),
                _ => {}
            }
        }
        conn
    }

    async fn read_msg(&mut self) -> (u8, Vec<u8>) {
        let mut hdr = [0u8; 5];
        self.stream.read_exact(&mut hdr).await.expect("header");
        let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        let mut body = vec![0u8; len.saturating_sub(4)];
        self.stream.read_exact(&mut body).await.expect("body");
        (hdr[0], body)
    }

    async fn query(&mut self, sql: &str, params: &[Option<&[u8]>]) -> WireReply {
        let mut parse = vec![0u8];
        parse.extend_from_slice(sql.as_bytes());
        parse.push(0);
        parse.extend_from_slice(&(params.len() as u16).to_be_bytes());
        parse.resize(parse.len() + params.len() * 4, 0);

        let mut bind = vec![0u8, 0u8];
        bind.extend_from_slice(&0u16.to_be_bytes());
        bind.extend_from_slice(&(params.len() as u16).to_be_bytes());
        for param in params {
            match param {
                Some(bytes) => {
                    bind.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                    bind.extend_from_slice(bytes);
                }
                None => bind.extend_from_slice(&(-1i32).to_be_bytes()),
            }
        }
        bind.extend_from_slice(&0i16.to_be_bytes());

        let mut out = Vec::new();
        for (tag, body) in [
            (b'P', parse.as_slice()),
            (b'B', bind.as_slice()),
            (b'D', b"P\0"),
            (b'E', b"\0\0\0\0\0"),
            (b'S', &[][..]),
        ] {
            out.push(tag);
            out.extend_from_slice(&((4 + body.len()) as i32).to_be_bytes());
            out.extend_from_slice(body);
        }
        self.stream.write_all(&out).await.expect("send extended");

        let mut frames = Vec::new();
        loop {
            let (tag, body) = self.read_msg().await;
            if tag == b'Z' {
                break;
            }
            frames.push((tag, body));
        }
        parse_wire_reply(&frames, sql)
    }
}

fn parse_wire_reply(frames: &[(u8, Vec<u8>)], sql: &str) -> WireReply {
    assert!(
        !frames.iter().any(|(t, _)| *t == b'E'),
        "unexpected ErrorResponse for '{sql}': {frames:?}"
    );
    let cols = frames
        .iter()
        .find(|(t, _)| *t == b'T')
        .map(|(_, body)| {
            let n = i16::from_be_bytes([body[0], body[1]]) as usize;
            let mut pos = 2;
            (0..n)
                .map(|_| {
                    let end = body[pos..].iter().position(|b| *b == 0).expect("nul");
                    let name = String::from_utf8_lossy(&body[pos..pos + end]).into_owned();
                    pos += end + 19;
                    name
                })
                .collect()
        })
        .unwrap_or_default();
    let rows = frames
        .iter()
        .filter(|(t, _)| *t == b'D')
        .map(|(_, body)| {
            let n = i16::from_be_bytes([body[0], body[1]]) as usize;
            let mut pos = 2;
            (0..n)
                .map(|_| {
                    let len = i32::from_be_bytes(body[pos..pos + 4].try_into().expect("4b"));
                    pos += 4;
                    if len < 0 {
                        None
                    } else {
                        let end = pos + len as usize;
                        let cell = String::from_utf8_lossy(&body[pos..end]).into_owned();
                        pos = end;
                        Some(cell)
                    }
                })
                .collect()
        })
        .collect();
    WireReply {
        cols,
        rows,
        tags: command_tags(frames),
    }
}

fn text_rows(rows: &[Vec<Option<String>>]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|r| r.iter().map(|c| c.clone().unwrap_or_default()).collect())
        .collect()
}

fn assert_wire(reply: &WireReply, cols: &[&str], rows: &[&[&str]], tag: &str, ctx: &str) {
    let expected_cols: Vec<String> = cols.iter().map(|s| (*s).to_owned()).collect();
    let expected_rows: Vec<Vec<String>> = rows
        .iter()
        .map(|r| r.iter().map(|c| (*c).to_owned()).collect())
        .collect();
    assert_eq!(reply.cols, expected_cols, "RowDescription ({ctx})");
    assert_eq!(text_rows(&reply.rows), expected_rows, "DataRows ({ctx})");
    assert_eq!(reply.tags, vec![tag.to_owned()], "tag ({ctx})");
}

async fn assert_simple(raw: &mut RawPgConn, sql: &str, cols: &[&str], rows: &[&[&str]], tag: &str) {
    let reply = parse_wire_reply(&raw.simple_query(sql).await, sql);
    assert_wire(&reply, cols, rows, tag, sql);
}

async fn assert_ext(
    ext: &mut ExtPgConn,
    sql: &str,
    params: &[Option<&[u8]>],
    cols: &[&str],
    rows: &[&[&str]],
    tag: &str,
) {
    let reply = ext.query(sql, params).await;
    assert_wire(&reply, cols, rows, tag, sql);
}

async fn simple_and_extended_empty(
    raw: &mut RawPgConn,
    ext: &mut ExtPgConn,
    sql: &str,
    cols: &[&str],
    tag: &str,
) {
    assert_simple(raw, sql, cols, &[], tag).await;
    assert_ext(ext, sql, &[], cols, &[], tag).await;
}

async fn simple_rows_pipe(client: &tokio_postgres::Client, sql: &str) -> Vec<String> {
    client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some(
                (0..r.len())
                    .map(|i| r.get(i).unwrap_or(""))
                    .collect::<Vec<_>>()
                    .join("|"),
            ),
            _ => None,
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_repro_540_simple_extended_computed_star_delete_and_explain() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION rc (id TEXT PRIMARY KEY, n INT) WITH (engine='columnar')")
        .await
        .expect("create rc");
    let mut raw = RawPgConn::connect(server.pg_port, "nodedb", "default").await;
    let mut ext = ExtPgConn::connect(server.pg_port, "nodedb", "default").await;

    // Newly-created empty collection before first INSERT (no engine yet on core).
    simple_and_extended_empty(
        &mut raw,
        &mut ext,
        "UPDATE rc SET n = 1 WHERE id = 'zz' RETURNING id, n",
        &["id", "n"],
        "UPDATE 0",
    )
    .await;
    simple_and_extended_empty(
        &mut raw,
        &mut ext,
        "DELETE FROM rc WHERE id = 'zz' RETURNING id, n",
        &["id", "n"],
        "DELETE 0",
    )
    .await;

    server
        .exec("INSERT INTO rc (id, n) VALUES ('a', 1), ('b', 2), ('c', 3)")
        .await
        .expect("seed");

    assert_simple(
        &mut raw,
        "UPDATE rc SET n = 5 WHERE id = 'a' RETURNING id, n",
        &["id", "n"],
        &[&["a", "5"]],
        "UPDATE 1",
    )
    .await;
    assert_ext(
        &mut ext,
        "UPDATE rc SET n = 6 WHERE id = 'a' RETURNING id, n",
        &[],
        &["id", "n"],
        &[&["a", "6"]],
        "UPDATE 1",
    )
    .await;
    assert_ext(
        &mut ext,
        "UPDATE rc SET n = $1 WHERE id = $2 RETURNING id, n",
        &[Some(b"7"), Some(b"a")],
        &["id", "n"],
        &[&["a", "7"]],
        "UPDATE 1",
    )
    .await;

    let stmt = server
        .client
        .prepare("UPDATE rc SET n = $1 WHERE id = $2 RETURNING id, n")
        .await
        .expect("prepare");
    assert_eq!(stmt.params(), &[Type::INT4, Type::TEXT]);
    let tp_rows = server
        .client
        .query(&stmt, &[&8i32, &"a"])
        .await
        .expect("exec prepared");
    assert_eq!(tp_rows.len(), 1);
    assert_eq!(tp_rows[0].get::<_, String>(0), "a");
    let n_val = match *tp_rows[0].columns()[1].type_() {
        Type::INT4 => i64::from(tp_rows[0].get::<_, i32>(1)),
        Type::INT8 => tp_rows[0].get::<_, i64>(1),
        ref other => panic!("unexpected column type {other:?}"),
    };
    assert_eq!(n_val, 8);

    simple_and_extended_empty(
        &mut raw,
        &mut ext,
        "UPDATE rc SET n = 1 WHERE id = 'zz' RETURNING id, n",
        &["id", "n"],
        "UPDATE 0",
    )
    .await;
    assert_ext(
        &mut ext,
        "UPDATE rc SET n = 2 WHERE id = 'a' RETURNING id, n * 2 AS twice",
        &[],
        &["id", "twice"],
        &[&["a", "4"]],
        "UPDATE 1",
    )
    .await;
    server
        .expect_error(
            "UPDATE rc SET n = 3 WHERE id = 'a' RETURNING nosuchcol",
            "does not exist",
        )
        .await;

    let multi = parse_wire_reply(
        &raw.simple_query("UPDATE rc SET n = n + 10 RETURNING *")
            .await,
        "multi *",
    );
    assert_eq!(multi.cols, vec!["id", "n"]);
    assert_eq!(multi.tags, vec!["UPDATE 3"]);
    let mut got_multi = text_rows(&multi.rows);
    got_multi.sort();
    assert_eq!(
        got_multi,
        vec![vec!["a", "12"], vec!["b", "12"], vec!["c", "13"]]
    );

    assert_simple(
        &mut raw,
        "DELETE FROM rc WHERE id = 'b' RETURNING id, n",
        &["id", "n"],
        &[&["b", "12"]],
        "DELETE 1",
    )
    .await;
    assert_ext(
        &mut ext,
        "DELETE FROM rc WHERE id = 'c' RETURNING id, n",
        &[],
        &["id", "n"],
        &[&["c", "13"]],
        "DELETE 1",
    )
    .await;
    assert_ext(
        &mut ext,
        "DELETE FROM rc WHERE id = $1 RETURNING id, n",
        &[Some(b"zz")],
        &["id", "n"],
        &[],
        "DELETE 0",
    )
    .await;
    assert_eq!(
        server
            .query_rows("SELECT id, n FROM rc ORDER BY id")
            .await
            .expect("select"),
        vec![vec!["a", "12"]]
    );

    let ex_upd = server
        .query_text("EXPLAIN UPDATE rc SET n = 1 WHERE id = 'a' RETURNING id, n")
        .await
        .expect("explain upd")
        .join("\n");
    assert!(ex_upd.contains("returning: Some("), "{ex_upd}");
    let ex_del = server
        .query_text("EXPLAIN DELETE FROM rc WHERE id = 'a' RETURNING id, n")
        .await
        .expect("explain del")
        .join("\n");
    assert!(ex_del.contains("returning: Some("), "{ex_del}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spatial_returning_simple_extended_predicate_and_index_consistency() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION rp (code TEXT PRIMARY KEY, geom GEOMETRY SPATIAL_INDEX, name VARCHAR) WITH (engine='spatial')")
        .await
        .expect("create rp");
    let mut raw = RawPgConn::connect(server.pg_port, "nodedb", "default").await;
    let mut ext = ExtPgConn::connect(server.pg_port, "nodedb", "default").await;

    simple_and_extended_empty(
        &mut raw,
        &mut ext,
        "UPDATE rp SET name = 'x' WHERE code = 'none' RETURNING code, name",
        &["code", "name"],
        "UPDATE 0",
    )
    .await;
    simple_and_extended_empty(
        &mut raw,
        &mut ext,
        "DELETE FROM rp WHERE code = 'none' RETURNING code, name",
        &["code", "name"],
        "DELETE 0",
    )
    .await;

    server
        .exec("INSERT INTO rp (code, geom, name) VALUES ('x', ST_Point(1.0, 2.0), 'p'), ('y', ST_Point(3.0, 4.0), 'q')")
        .await
        .expect("seed rp");
    assert_simple(
        &mut raw,
        "UPDATE rp SET name = 'z' WHERE code = 'x' RETURNING code, name",
        &["code", "name"],
        &[&["x", "z"]],
        "UPDATE 1",
    )
    .await;
    assert_simple(
        &mut raw,
        "DELETE FROM rp WHERE code = 'y' RETURNING code, name",
        &["code", "name"],
        &[&["y", "q"]],
        "DELETE 1",
    )
    .await;
    assert_ext(
        &mut ext,
        "UPDATE rp SET name = $1 WHERE code = $2 RETURNING code, name",
        &[Some(b"w"), Some(b"x")],
        &["code", "name"],
        &[&["x", "w"]],
        "UPDATE 1",
    )
    .await;

    let move_row = ext
        .query("UPDATE rp SET geom = ST_Point(10.0, 20.0), name = 'moved' WHERE code = 'x' RETURNING *", &[])
        .await;
    assert_eq!(move_row.cols, vec!["code", "geom", "name"]);
    assert_eq!(move_row.tags, vec!["UPDATE 1"]);
    assert_eq!(move_row.rows.len(), 1);
    assert_eq!(move_row.rows[0][0].as_deref(), Some("x"));
    assert_eq!(move_row.rows[0][2].as_deref(), Some("moved"));

    assert_eq!(
        server
            .query_text("SELECT code FROM rp WHERE ST_DWithin(geom, ST_Point(10.0, 20.0), 1000)")
            .await
            .expect("moved"),
        vec!["x"]
    );
    assert!(
        server
            .query_text("SELECT code FROM rp WHERE ST_DWithin(geom, ST_Point(1.0, 2.0), 1000)")
            .await
            .expect("old")
            .is_empty()
    );

    assert_ext(
        &mut ext,
        "DELETE FROM rp WHERE ST_DWithin(geom, ST_Point(10.0, 20.0), 1000) RETURNING code, name",
        &[],
        &["code", "name"],
        &[&["x", "moved"]],
        "DELETE 1",
    )
    .await;
    assert!(
        server
            .query_rows("SELECT code FROM rp")
            .await
            .expect("empty")
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn keyless_named_pk_change_and_composite_pk_returning() {
    let server = TestServer::start().await;
    let mut raw = RawPgConn::connect(server.pg_port, "nodedb", "default").await;

    server
        .exec("CREATE COLLECTION rck (a INT, b TEXT) WITH (engine='columnar')")
        .await
        .expect("rck");
    server
        .exec("INSERT INTO rck (a, b) VALUES (1, 'x'), (2, 'y')")
        .await
        .expect("seed rck");
    assert_simple(
        &mut raw,
        "UPDATE rck SET b = 'z' WHERE a = 1 RETURNING a, b",
        &["a", "b"],
        &[&["1", "z"]],
        "UPDATE 1",
    )
    .await;
    let ks = parse_wire_reply(
        &raw.simple_query("UPDATE rck SET b = 'w' WHERE a = 1 RETURNING *")
            .await,
        "rck *",
    );
    assert_eq!(ks.cols, vec!["id", "a", "b"]);
    assert_eq!(ks.tags, vec!["UPDATE 1"]);
    assert_eq!(
        text_rows(&ks.rows),
        server
            .query_rows("SELECT * FROM rck WHERE a = 1")
            .await
            .expect("select *")
    );
    assert_simple(
        &mut raw,
        "DELETE FROM rck WHERE a = 2 RETURNING a, b",
        &["a", "b"],
        &[&["2", "y"]],
        "DELETE 1",
    )
    .await;

    server
        .exec(
            "CREATE COLLECTION rsk (geom GEOMETRY SPATIAL_INDEX, tag TEXT) WITH (engine='spatial')",
        )
        .await
        .expect("rsk");
    server
        .exec("INSERT INTO rsk (geom, tag) VALUES (ST_Point(0.0, 0.0), 't1')")
        .await
        .expect("seed rsk");
    assert_simple(
        &mut raw,
        "UPDATE rsk SET tag = 't2' WHERE tag = 't1' RETURNING tag",
        &["tag"],
        &[&["t2"]],
        "UPDATE 1",
    )
    .await;
    assert_simple(
        &mut raw,
        "DELETE FROM rsk WHERE tag = 't2' RETURNING tag",
        &["tag"],
        &[&["t2"]],
        "DELETE 1",
    )
    .await;

    server
        .exec("CREATE COLLECTION items (sku TEXT PRIMARY KEY, qty INT) WITH (engine='columnar')")
        .await
        .expect("items");
    server
        .exec("INSERT INTO items (sku, qty) VALUES ('s1', 5)")
        .await
        .expect("seed items");
    assert_simple(
        &mut raw,
        "UPDATE items SET sku = 's2', qty = 9 WHERE sku = 's1' RETURNING sku, qty",
        &["sku", "qty"],
        &[&["s2", "9"]],
        "UPDATE 1",
    )
    .await;
    assert_simple(
        &mut raw,
        "DELETE FROM items WHERE sku = 's2' RETURNING sku, qty",
        &["sku", "qty"],
        &[&["s2", "9"]],
        "DELETE 1",
    )
    .await;

    server.exec("CREATE COLLECTION grid (region TEXT PRIMARY KEY, slot INT PRIMARY KEY, v INT) WITH (engine='columnar')").await.expect("grid");
    server
        .exec("INSERT INTO grid (region, slot, v) VALUES ('eu', 1, 10), ('eu', 2, 20)")
        .await
        .expect("seed grid");
    let cg = parse_wire_reply(
        &raw.simple_query(
            "UPDATE grid SET v = v + 5 WHERE region = 'eu' RETURNING region, slot, v",
        )
        .await,
        "grid upd",
    );
    assert_eq!(cg.cols, vec!["region", "slot", "v"]);
    assert_eq!(cg.tags, vec!["UPDATE 2"]);
    let mut cg_rows = text_rows(&cg.rows);
    cg_rows.sort();
    assert_eq!(cg_rows, vec![vec!["eu", "1", "15"], vec!["eu", "2", "25"]]);
    assert_simple(
        &mut raw,
        "DELETE FROM grid WHERE region = 'eu' AND slot = 1 RETURNING region, slot, v",
        &["region", "slot", "v"],
        &[&["eu", "1", "15"]],
        "DELETE 1",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn explicit_transaction_commit_and_rollback_columnar_and_spatial() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION tx_empty (id TEXT PRIMARY KEY, n INT) WITH (engine='columnar')")
        .await
        .expect("tx_empty");
    server
        .exec("CREATE COLLECTION tx_col (id TEXT PRIMARY KEY, n INT) WITH (engine='columnar')")
        .await
        .expect("tx_col");
    server.exec("CREATE COLLECTION tx_sp (code TEXT PRIMARY KEY, geom GEOMETRY SPATIAL_INDEX, n INT) WITH (engine='spatial')").await.expect("tx_sp");
    server
        .exec("INSERT INTO tx_col (id, n) VALUES ('k1', 10), ('k2', 20)")
        .await
        .expect("seed tx_col");
    server.exec("INSERT INTO tx_sp (code, geom, n) VALUES ('s1', ST_Point(1.0, 2.0), 10), ('s2', ST_Point(3.0, 4.0), 20)").await.expect("seed tx_sp");

    let mut raw = RawPgConn::connect(server.pg_port, "nodedb", "default").await;
    assert_eq!(
        command_tags(&raw.simple_query("BEGIN").await),
        vec!["BEGIN"]
    );
    assert_simple(
        &mut raw,
        "UPDATE tx_empty SET n = 1 WHERE id = 'z' RETURNING id, n",
        &["id", "n"],
        &[],
        "UPDATE 0",
    )
    .await;

    raw.simple_query("INSERT INTO tx_col (id, n) VALUES ('k3', 30)")
        .await;
    let cu = parse_wire_reply(
        &raw.simple_query("UPDATE tx_col SET n = n + 1 WHERE id IN ('k1', 'k3') RETURNING id, n")
            .await,
        "tx upd",
    );
    assert_eq!(cu.tags, vec!["UPDATE 2"]);
    let mut cu_rows = text_rows(&cu.rows);
    cu_rows.sort();
    assert_eq!(cu_rows, vec![vec!["k1", "11"], vec!["k3", "31"]]);

    let cd = parse_wire_reply(
        &raw.simple_query("DELETE FROM tx_col WHERE id IN ('k1', 'k3') RETURNING id, n")
            .await,
        "tx del",
    );
    assert_eq!(cd.tags, vec!["DELETE 2"]);
    let mut cd_rows = text_rows(&cd.rows);
    cd_rows.sort();
    assert_eq!(cd_rows, vec![vec!["k1", "11"], vec!["k3", "31"]]);

    assert_simple(
        &mut raw,
        "UPDATE tx_sp SET n = 99 WHERE code = 's1' RETURNING code, n",
        &["code", "n"],
        &[&["s1", "99"]],
        "UPDATE 1",
    )
    .await;
    assert_simple(
        &mut raw,
        "DELETE FROM tx_sp WHERE code = 's1' RETURNING code, n",
        &["code", "n"],
        &[&["s1", "99"]],
        "DELETE 1",
    )
    .await;
    assert_eq!(
        command_tags(&raw.simple_query("COMMIT").await),
        vec!["COMMIT"]
    );

    assert_eq!(
        server
            .query_rows("SELECT id, n FROM tx_col ORDER BY id")
            .await
            .expect("col after"),
        vec![vec!["k2", "20"]]
    );
    assert_eq!(
        server
            .query_rows("SELECT code, n FROM tx_sp ORDER BY code")
            .await
            .expect("sp after"),
        vec![vec!["s2", "20"]]
    );

    assert_eq!(
        command_tags(&raw.simple_query("BEGIN").await),
        vec!["BEGIN"]
    );
    assert_simple(
        &mut raw,
        "UPDATE tx_col SET n = 999 WHERE id = 'k2' RETURNING id, n",
        &["id", "n"],
        &[&["k2", "999"]],
        "UPDATE 1",
    )
    .await;
    assert_simple(
        &mut raw,
        "DELETE FROM tx_sp WHERE code = 's2' RETURNING code, n",
        &["code", "n"],
        &[&["s2", "20"]],
        "DELETE 1",
    )
    .await;
    assert_eq!(
        command_tags(&raw.simple_query("ROLLBACK").await),
        vec!["ROLLBACK"]
    );
    assert_eq!(
        server
            .query_rows("SELECT id, n FROM tx_col")
            .await
            .expect("col rb"),
        vec![vec!["k2", "20"]]
    );
    assert_eq!(
        server
            .query_rows("SELECT code, n FROM tx_sp")
            .await
            .expect("sp rb"),
        vec![vec!["s2", "20"]]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_returning_honors_rls_and_redaction_policies() {
    let server = TestServer::start().await;
    let user = "ret540_user";
    server.create_user(user, PASSWORD, "readwrite").await;

    server.exec("CREATE COLLECTION rls_read (id TEXT PRIMARY KEY, owner TEXT, n INT) WITH (engine='columnar')").await.expect("rls_read");
    server
        .exec(&format!(
            "INSERT INTO rls_read (id, owner, n) VALUES ('r1', '{user}', 1), ('r2', 'alice', 2)"
        ))
        .await
        .expect("seed");
    server
        .exec("CREATE RLS POLICY p_read ON rls_read FOR READ USING (owner = $auth.username)")
        .await
        .expect("read policy");

    let (client, handle) = server.connect_as(user, PASSWORD).await.expect("connect");
    assert_eq!(
        simple_rows_pipe(&client, "UPDATE rls_read SET n = n + 10 RETURNING id, n").await,
        vec!["r1|11"]
    );
    assert_eq!(
        server
            .query_rows("SELECT id, n FROM rls_read ORDER BY id")
            .await
            .expect("super read"),
        vec![vec!["r1", "11"], vec!["r2", "12"]]
    );
    assert!(
        simple_rows_pipe(
            &client,
            "DELETE FROM rls_read WHERE id = 'r2' RETURNING id, n"
        )
        .await
        .is_empty()
    );
    assert_eq!(
        server
            .query_rows("SELECT id, n FROM rls_read")
            .await
            .expect("super after"),
        vec![vec!["r1", "11"]]
    );

    server.exec("CREATE COLLECTION rls_wr (id TEXT PRIMARY KEY, owner TEXT, secret TEXT, n INT) WITH (engine='columnar')").await.expect("rls_wr");
    server.exec(&format!("INSERT INTO rls_wr (id, owner, secret, n) VALUES ('m1', '{user}', 'top1', 10), ('m2', 'alice', 'top2', 20)")).await.expect("seed");
    server
        .exec("CREATE RLS POLICY p_wr ON rls_wr FOR WRITE USING (owner = $auth.username)")
        .await
        .expect("write policy");
    server
        .exec("CREATE REDACTION POLICY p_mask ON rls_wr FOR ROLE readwrite (secret MASK '***')")
        .await
        .expect("redaction");

    for denied in [
        "UPDATE rls_wr SET owner = 'alice' WHERE id = 'm1' RETURNING id",
        "DELETE FROM rls_wr WHERE id = 'm2' RETURNING id",
    ] {
        let err = client.simple_query(denied).await.expect_err(denied);
        assert!(
            err.as_db_error()
                .is_some_and(|e| e.message().contains("RLS")),
            "{err:?}"
        );
    }
    assert_eq!(
        server
            .query_rows("SELECT id, owner, n FROM rls_wr ORDER BY id")
            .await
            .expect("unchanged"),
        vec![vec!["m1", user, "10"], vec!["m2", "alice", "20"]]
    );

    assert_eq!(
        simple_rows_pipe(
            &client,
            "UPDATE rls_wr SET secret = 'snew', n = 99 WHERE id = 'm1' RETURNING id, secret, n"
        )
        .await,
        vec!["m1|***|99"]
    );
    assert_eq!(
        server
            .query_rows("SELECT secret, n FROM rls_wr WHERE id = 'm1'")
            .await
            .expect("stored"),
        vec![vec!["snew", "99"]]
    );
    assert_eq!(
        simple_rows_pipe(
            &client,
            "DELETE FROM rls_wr WHERE id = 'm1' RETURNING id, secret"
        )
        .await,
        vec!["m1|***"]
    );

    drop(client);
    handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multicore_columnar_and_spatial_returning() {
    let server = TestServer::start_multicores(4).await;
    server
        .exec("CREATE COLLECTION mc_col (id TEXT PRIMARY KEY, n INT) WITH (engine='columnar')")
        .await
        .expect("mc_col");
    server.exec("CREATE COLLECTION mc_sp (code TEXT PRIMARY KEY, geom GEOMETRY SPATIAL_INDEX, n INT) WITH (engine='spatial')").await.expect("mc_sp");
    server
        .exec("INSERT INTO mc_col (id, n) VALUES ('a', 1), ('b', 2)")
        .await
        .expect("seed mc_col");
    server.exec("INSERT INTO mc_sp (code, geom, n) VALUES ('p1', ST_Point(1.0, 2.0), 10), ('p2', ST_Point(3.0, 4.0), 20)").await.expect("seed mc_sp");

    let mut raw = RawPgConn::connect(server.pg_port, "nodedb", "default").await;
    let mut ext = ExtPgConn::connect(server.pg_port, "nodedb", "default").await;

    assert_ext(
        &mut ext,
        "UPDATE mc_col SET n = $1 WHERE id = $2 RETURNING id, n * 2 AS twice",
        &[Some(b"5"), Some(b"a")],
        &["id", "twice"],
        &[&["a", "10"]],
        "UPDATE 1",
    )
    .await;
    assert_simple(
        &mut raw,
        "DELETE FROM mc_col WHERE id = 'a' RETURNING id, n",
        &["id", "n"],
        &[&["a", "5"]],
        "DELETE 1",
    )
    .await;
    assert_ext(
        &mut ext,
        "UPDATE mc_sp SET n = 77 WHERE code = 'p1' RETURNING code, n",
        &[],
        &["code", "n"],
        &[&["p1", "77"]],
        "UPDATE 1",
    )
    .await;

    assert_eq!(
        command_tags(&raw.simple_query("BEGIN").await),
        vec!["BEGIN"]
    );
    assert_simple(
        &mut raw,
        "UPDATE mc_sp SET n = 88 WHERE code = 'p1' RETURNING code, n",
        &["code", "n"],
        &[&["p1", "88"]],
        "UPDATE 1",
    )
    .await;
    assert_simple(
        &mut raw,
        "DELETE FROM mc_sp WHERE code = 'p2' RETURNING code, n",
        &["code", "n"],
        &[&["p2", "20"]],
        "DELETE 1",
    )
    .await;
    assert_eq!(
        command_tags(&raw.simple_query("COMMIT").await),
        vec!["COMMIT"]
    );

    assert_eq!(
        server
            .query_rows("SELECT code, n FROM mc_sp ORDER BY code")
            .await
            .expect("mc_sp"),
        vec![vec!["p1", "88"]]
    );
}
