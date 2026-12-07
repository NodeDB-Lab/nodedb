// SPDX-License-Identifier: BUSL-1.1

//! Wire tests ensuring KV puts, batch puts, SQL upserts, and RESP writes
//! enforce write policies on existing replaced rows across RESP, SQL, and native
//! protocols.

use std::net::SocketAddr;
use std::time::Duration;

use nodedb_test_support::native_harness::{open_trust_session, send_request};
use nodedb_types::protocol::OpCode;
use nodedb_types::protocol::opcodes::ResponseStatus;
use nodedb_types::protocol::text_fields::TextFields;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::harness::TestServer;
use crate::harness::resp_client::Reply;

fn test_secret(label: &str) -> String {
    format!("{label}-{}-pw", std::process::id())
}

fn msgpack_row(id: &str, owner: &str, note: &str) -> Vec<u8> {
    nodedb_types::json_to_msgpack(&serde_json::json!({
        "id": id,
        "owner": owner,
        "note": note,
    }))
    .expect("encode msgpack KV row")
}

struct RespBytesClient {
    stream: TcpStream,
    buf: Vec<u8>,
}

impl RespBytesClient {
    async fn session(addr: SocketAddr, user: &str, password: &str, collection: &str) -> Self {
        let stream = TcpStream::connect(addr).await.expect("RESP connect");
        let mut client = Self {
            stream,
            buf: Vec::new(),
        };
        let auth = client
            .cmd_bytes(&[b"AUTH", user.as_bytes(), password.as_bytes()])
            .await;
        assert!(!auth.is_error(), "RESP AUTH as {user} failed: {auth:?}");
        let select = client.cmd_bytes(&[b"SELECT", collection.as_bytes()]).await;
        assert!(!select.is_error(), "SELECT {collection} failed: {select:?}");
        client
    }

    async fn cmd_bytes(&mut self, args: &[&[u8]]) -> Reply {
        let mut out = Vec::new();
        out.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
        for arg in args {
            out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
            out.extend_from_slice(arg);
            out.extend_from_slice(b"\r\n");
        }
        self.stream.write_all(&out).await.expect("RESP write");
        self.read_reply().await
    }

    async fn read_reply(&mut self) -> Reply {
        loop {
            if let Some((reply, consumed)) = parse_resp(&self.buf) {
                self.buf.drain(..consumed);
                return reply;
            }
            let mut chunk = vec![0u8; 8192];
            let n = tokio::time::timeout(Duration::from_secs(10), self.stream.read(&mut chunk))
                .await
                .expect("RESP read timed out")
                .expect("RESP read");
            assert!(n > 0, "RESP connection closed mid-reply");
            self.buf.extend_from_slice(&chunk[..n]);
        }
    }
}

fn parse_resp(buf: &[u8]) -> Option<(Reply, usize)> {
    let line_end = buf.windows(2).position(|w| w == b"\r\n")?;
    let line = std::str::from_utf8(&buf[1..line_end]).ok()?.to_string();
    let head = *buf.first()?;
    let after_line = line_end + 2;
    match head {
        b'+' => Some((Reply::Simple(line), after_line)),
        b'-' => Some((Reply::Error(line), after_line)),
        b':' => Some((Reply::Integer(line.parse().ok()?), after_line)),
        b'$' => {
            let len: i64 = line.parse().ok()?;
            if len < 0 {
                return Some((Reply::Bulk(None), after_line));
            }
            let len = len as usize;
            if buf.len() < after_line + len + 2 {
                return None;
            }
            let body = String::from_utf8_lossy(&buf[after_line..after_line + len]).into_owned();
            Some((Reply::Bulk(Some(body)), after_line + len + 2))
        }
        b'*' => {
            let count: i64 = line.parse().ok()?;
            if count < 0 {
                return Some((Reply::Array(Vec::new()), after_line));
            }
            let mut items = Vec::new();
            let mut offset = after_line;
            for _ in 0..count {
                let (item, used) = parse_resp(&buf[offset..])?;
                items.push(item);
                offset += used;
            }
            Some((Reply::Array(items), offset))
        }
        _ => None,
    }
}

async fn write_policy(server: &TestServer, policy: &str, collection: &str) {
    server
        .exec(&format!(
            "CREATE RLS POLICY {policy} ON {collection} FOR WRITE \
             USING (owner = $auth.username)"
        ))
        .await
        .unwrap_or_else(|e| panic!("create write policy {policy}: {e}"));
}

async fn seed(server: &TestServer, collection: &str, user: &str, password: &str) {
    server
        .exec(&format!(
            "CREATE COLLECTION {collection} \
             (id TEXT PRIMARY KEY, owner TEXT, note TEXT) \
             WITH (engine='kv')"
        ))
        .await
        .unwrap_or_else(|e| panic!("create {collection}: {e}"));
    for (id, owner) in [("r_mine", user), ("r_theirs", "alice")] {
        server
            .exec(&format!(
                "INSERT INTO {collection} (id, owner, note) \
                 VALUES ('{id}', '{owner}', 'before')"
            ))
            .await
            .unwrap_or_else(|e| panic!("seed {collection}/{id}: {e}"));
    }
    server.create_user(user, password, "readwrite").await;
}

async fn run_as(server: &TestServer, user: &str, password: &str, sql: &str) -> Result<(), String> {
    let (client, handle) = server
        .connect_as(user, password)
        .await
        .unwrap_or_else(|e| panic!("connect as {user}: {e}"));
    let result = client.simple_query(sql).await.map(|_| ()).map_err(|e| {
        e.as_db_error()
            .map(|db| db.message().to_string())
            .unwrap_or_else(|| e.to_string())
    });
    drop(client);
    handle.abort();
    result
}

fn assert_rls_denied(result: Result<(), String>, what: &str) {
    match result {
        Ok(()) => panic!("{what} must be refused, but it succeeded"),
        Err(message) => assert!(
            message.contains("RLS"),
            "{what} must be refused by the RLS policy, got: {message}"
        ),
    }
}

fn assert_resp_rls_denied(reply: &Reply, what: &str) {
    match reply {
        Reply::Error(msg) => assert!(
            msg.starts_with("NOPERM") && msg.contains("RLS"),
            "{what} must return NOPERM RLS error, got: {msg}"
        ),
        other => panic!("{what} must fail with NOPERM RLS error, got: {other:?}"),
    }
}

fn row(id: &str, owner: &str, note: &str) -> Vec<String> {
    vec![id.to_string(), owner.to_string(), note.to_string()]
}

async fn stored(server: &TestServer, collection: &str) -> Vec<Vec<String>> {
    server
        .query_rows(&format!(
            "SELECT id, owner, note FROM {collection} ORDER BY id"
        ))
        .await
        .unwrap_or_else(|e| panic!("read back {collection}: {e}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resp_set_and_mset_cannot_overwrite_another_owners_row() {
    let server = TestServer::start().await;
    let user = "kv_takeover_resp_user";
    let pw = test_secret(user);
    seed(&server, "kv_takeover_resp", user, &pw).await;
    write_policy(&server, "kv_takeover_resp_owner", "kv_takeover_resp").await;

    let addr: SocketAddr = format!("127.0.0.1:{}", server.resp_port)
        .parse()
        .expect("loopback RESP address");
    let mut resp = RespBytesClient::session(addr, user, &pw, "kv_takeover_resp").await;

    let hijack = msgpack_row("r_theirs", user, "hijacked");
    let ok_new = msgpack_row("r_resp_new", user, "resp_new");
    let ok_mine = msgpack_row("r_mine", user, "resp_updated");

    let set_theirs = resp.cmd_bytes(&[b"SET", b"r_theirs", &hijack]).await;
    assert_resp_rls_denied(&set_theirs, "RESP SET overwriting another owner's key");

    let mset_mixed = resp
        .cmd_bytes(&[b"MSET", b"r_resp_new", &ok_new, b"r_theirs", &hijack])
        .await;
    assert_resp_rls_denied(
        &mset_mixed,
        "RESP MSET mixing a new key and another owner's key",
    );

    assert_eq!(
        stored(&server, "kv_takeover_resp").await,
        vec![
            row("r_mine", user, "before"),
            row("r_theirs", "alice", "before")
        ],
        "refused RESP writes must leave Alice's row untouched and write no partial new key"
    );

    let set_mine = resp.cmd_bytes(&[b"SET", b"r_mine", &ok_mine]).await;
    assert_eq!(set_mine, Reply::Simple("OK".to_string()));

    let set_new = resp.cmd_bytes(&[b"SET", b"r_resp_new", &ok_new]).await;
    assert_eq!(set_new, Reply::Simple("OK".to_string()));

    assert_eq!(
        stored(&server, "kv_takeover_resp").await,
        vec![
            row("r_mine", user, "resp_updated"),
            row("r_resp_new", user, "resp_new"),
            row("r_theirs", "alice", "before"),
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_upsert_on_conflict_and_txn_cannot_overwrite_another_owners_row() {
    let server = TestServer::start().await;
    let user = "kv_takeover_sql_user";
    let pw = test_secret(user);
    seed(&server, "kv_takeover_sql", user, &pw).await;
    write_policy(&server, "kv_takeover_sql_owner", "kv_takeover_sql").await;

    assert_rls_denied(
        run_as(
            &server,
            user,
            &pw,
            &format!(
                "UPSERT INTO kv_takeover_sql (id, owner, note) \
                 VALUES ('r_theirs', '{user}', 'hijacked')"
            ),
        )
        .await,
        "KV SQL UPSERT targeting another owner's row",
    );

    assert_rls_denied(
        run_as(
            &server,
            user,
            &pw,
            &format!(
                "UPSERT INTO kv_takeover_sql (id, owner, note) \
                 VALUES ('r_ok', '{user}', 'ok'), ('r_theirs', '{user}', 'hijacked')"
            ),
        )
        .await,
        "KV SQL multi-row UPSERT mixing own new row and another owner's row",
    );

    assert_rls_denied(
        run_as(
            &server,
            user,
            &pw,
            &format!(
                "INSERT INTO kv_takeover_sql (id, owner, note) \
                 VALUES ('r_theirs', '{user}', 'hijacked') \
                 ON CONFLICT (id) DO UPDATE SET owner = EXCLUDED.owner, note = EXCLUDED.note"
            ),
        )
        .await,
        "KV SQL ON CONFLICT DO UPDATE taking over another owner's row",
    );

    assert_rls_denied(
        run_as(
            &server,
            user,
            &pw,
            &format!(
                "UPDATE kv_takeover_sql SET owner = '{user}', note = 'hijacked' \
                 WHERE id = 'r_theirs'"
            ),
        )
        .await,
        "KV SQL UPDATE taking over another owner's row",
    );

    let (client, handle) = server
        .connect_as(user, &pw)
        .await
        .expect("connect transactional user");
    client.simple_query("BEGIN").await.expect("begin");
    let tx_err = client
        .simple_query(&format!(
            "UPSERT INTO kv_takeover_sql (id, owner, note) \
             VALUES ('r_theirs', '{user}', 'tx_hijacked')"
        ))
        .await
        .map(|_| ())
        .map_err(|e| {
            e.as_db_error()
                .map(|db| db.message().to_string())
                .unwrap_or_else(|| e.to_string())
        });
    assert_rls_denied(tx_err, "in-transaction KV UPSERT targeting another owner");
    let _ = client.simple_query("ROLLBACK").await;
    drop(client);
    handle.abort();

    assert_eq!(
        stored(&server, "kv_takeover_sql").await,
        vec![
            row("r_mine", user, "before"),
            row("r_theirs", "alice", "before")
        ]
    );

    run_as(
        &server,
        user,
        &pw,
        &format!(
            "UPSERT INTO kv_takeover_sql (id, owner, note) \
             VALUES ('r_mine', '{user}', 'mine_upserted'), ('r_fresh', '{user}', 'fresh_row')"
        ),
    )
    .await
    .expect("own-row + new-key KV UPSERT must apply");

    run_as(
        &server,
        user,
        &pw,
        &format!(
            "INSERT INTO kv_takeover_sql (id, owner, note) \
             VALUES ('r_mine', '{user}', 'mine_conflict') \
             ON CONFLICT (id) DO UPDATE SET owner = EXCLUDED.owner, note = EXCLUDED.note"
        ),
    )
    .await
    .expect("own-row KV ON CONFLICT DO UPDATE must apply");

    assert_eq!(
        stored(&server, "kv_takeover_sql").await,
        vec![
            row("r_fresh", user, "fresh_row"),
            row("r_mine", user, "mine_conflict"),
            row("r_theirs", "alice", "before"),
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_point_put_and_batch_put_cannot_overwrite_another_owners_row() {
    let server = TestServer::start().await;
    let user = "kv_takeover_nat_user";
    let pw = test_secret(user);
    seed(&server, "kv_takeover_nat", user, &pw).await;
    write_policy(&server, "kv_takeover_nat_owner", "kv_takeover_nat").await;

    let mut native = open_trust_session(server.native_port, user).await;
    let hijack = msgpack_row("r_theirs", user, "native_hijack");
    let ok_new = msgpack_row("r_native_new", user, "native_new");
    let ok_mine = msgpack_row("r_mine", user, "native_updated");

    let point_resp = send_request(
        &mut native,
        10,
        OpCode::PointPut,
        TextFields {
            collection: Some("kv_takeover_nat".to_string()),
            document_id: Some("r_theirs".to_string()),
            data: Some(hijack.clone()),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(point_resp.status, ResponseStatus::Error, "{point_resp:?}");
    let point_msg = point_resp
        .error
        .as_ref()
        .map(|e| e.message.as_str())
        .unwrap_or_default();
    assert!(
        point_msg.contains("RLS"),
        "native PointPut takeover must fail with RLS: {point_msg}"
    );

    let batch_resp = send_request(
        &mut native,
        11,
        OpCode::KvBatchPut,
        TextFields {
            collection: Some("kv_takeover_nat".to_string()),
            entries: Some(vec![
                (b"r_native_new".to_vec(), ok_new.clone()),
                (b"r_theirs".to_vec(), hijack),
            ]),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(batch_resp.status, ResponseStatus::Error, "{batch_resp:?}");
    let batch_msg = batch_resp
        .error
        .as_ref()
        .map(|e| e.message.as_str())
        .unwrap_or_default();
    assert!(
        batch_msg.contains("RLS"),
        "native KvBatchPut takeover must fail with RLS: {batch_msg}"
    );

    assert_eq!(
        stored(&server, "kv_takeover_nat").await,
        vec![
            row("r_mine", user, "before"),
            row("r_theirs", "alice", "before")
        ],
        "refused native writes must leave every stored row untouched"
    );

    let ok_point = send_request(
        &mut native,
        12,
        OpCode::PointPut,
        TextFields {
            collection: Some("kv_takeover_nat".to_string()),
            document_id: Some("r_mine".to_string()),
            data: Some(ok_mine),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(ok_point.status, ResponseStatus::Ok, "{ok_point:?}");

    let ok_batch = send_request(
        &mut native,
        13,
        OpCode::KvBatchPut,
        TextFields {
            collection: Some("kv_takeover_nat".to_string()),
            entries: Some(vec![(b"r_native_new".to_vec(), ok_new)]),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(ok_batch.status, ResponseStatus::Ok, "{ok_batch:?}");

    assert_eq!(
        stored(&server, "kv_takeover_nat").await,
        vec![
            row("r_mine", user, "native_updated"),
            row("r_native_new", user, "native_new"),
            row("r_theirs", "alice", "before"),
        ]
    );
}
