// SPDX-License-Identifier: BUSL-1.1

//! A clone read names each KV row by its real KV key, never by a body field.
//!
//! A native put stores its body raw, so a body can carry its own `key` or
//! `id` field. Neither field names the row: a clone read shadows and
//! tombstones source rows by the real key, and the document surrogate
//! tombstones never apply to a KV row.
//!
//! Setup runs over pgwire. The puts run over native, on a session that
//! authenticates straight into its database.

use nodedb_test_support::native_harness::{do_handshake, send_request};
use nodedb_test_support::pgwire_harness::TestServer;
use tokio::net::TcpStream;

use nodedb_types::protocol::opcodes::ResponseStatus;
use nodedb_types::protocol::text_fields::TextFields;
use nodedb_types::protocol::{AuthMethod, HelloFrame, OpCode};

/// A KV collection keyed by `k`, so a body cell named `key` is a decoy.
const ITEMS: &str = "CREATE COLLECTION items (k TEXT PRIMARY KEY, v TEXT) WITH (engine='kv')";

/// A native session authenticated into `database`.
async fn native_session(srv: &TestServer, database: &str) -> TcpStream {
    let username = srv
        .shared
        .credentials
        .configured_trust_superuser()
        .expect("read configured trust superuser")
        .expect("harness runs in AuthMode::Trust");
    let addr = format!("127.0.0.1:{}", srv.native_port)
        .parse()
        .expect("native addr");
    let (mut stream, _ack) = do_handshake(addr, &HelloFrame::current())
        .await
        .expect("native handshake");
    let auth = send_request(
        &mut stream,
        1,
        OpCode::Auth,
        TextFields {
            auth: Some(AuthMethod::Trust { username }),
            database: Some(database.into()),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(auth.status, ResponseStatus::Ok, "native auth: {auth:?}");
    stream
}

/// Put `body` under KV key `key` of `items` in `database`. The body is stored
/// raw.
async fn native_put(srv: &TestServer, database: &str, key: &str, body: serde_json::Value) {
    let mut stream = native_session(srv, database).await;
    let response = send_request(
        &mut stream,
        2,
        OpCode::PointPut,
        TextFields {
            collection: Some("items".into()),
            document_id: Some(key.into()),
            data: Some(nodedb_types::json_to_msgpack(&body).expect("encode body")),
            ..Default::default()
        },
    )
    .await;
    assert!(
        response.error.is_none(),
        "native put {database}.items/{key}: {:?}",
        response.error
    );
}

async fn exec_all(srv: &TestServer, statements: &[&str]) {
    for sql in statements {
        srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

async fn rows(srv: &TestServer, sql: &str) -> Vec<Vec<String>> {
    srv.query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// Clone `source` as `clone` and leave the session in the clone.
async fn clone_into(srv: &TestServer, source: &str, clone: &str) {
    exec_all(
        srv,
        &[
            "USE DATABASE default",
            &format!("CLONE DATABASE {clone} FROM {source}"),
            &format!("USE DATABASE {clone}"),
        ],
    )
    .await;
}

fn one(value: &str) -> Vec<Vec<String>> {
    vec![vec![value.to_string()]]
}

/// A source row whose body holds `key: "decoy"` and a clone write of its
/// real key read as one row: the clone's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clone_write_hides_a_source_kv_row_with_a_decoy_key_cell() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &["CREATE DATABASE nki_src", "USE DATABASE nki_src", ITEMS],
    )
    .await;
    native_put(
        &srv,
        "nki_src",
        "real",
        serde_json::json!({ "key": "decoy", "v": "a" }),
    )
    .await;
    clone_into(&srv, "nki_src", "nki_tgt").await;

    native_put(&srv, "nki_tgt", "real", serde_json::json!({ "v": "b" })).await;

    assert_eq!(rows(&srv, "SELECT v FROM items").await, one("b"));
    assert_eq!(
        rows(&srv, "SELECT v FROM items WHERE k = 'real'").await,
        one("b")
    );
    assert_eq!(
        rows(&srv, "SELECT v FROM items ORDER BY v LIMIT 5").await,
        one("b")
    );

    srv.exec("USE DATABASE nki_src").await.expect("use source");
    assert_eq!(
        rows(&srv, "SELECT v FROM items").await,
        one("a"),
        "the source never changes"
    );
    srv.graceful_shutdown().await;
}

/// A source row deleted on the clone stays hidden, though its body holds a
/// `key` cell.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clone_delete_hides_a_source_kv_row_with_a_decoy_key_cell() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE DATABASE nkd_src",
            "USE DATABASE nkd_src",
            ITEMS,
            "INSERT INTO items (k, v) VALUES ('kept', 'y')",
        ],
    )
    .await;
    native_put(
        &srv,
        "nkd_src",
        "gone",
        serde_json::json!({ "key": "decoy", "v": "x" }),
    )
    .await;
    clone_into(&srv, "nkd_src", "nkd_tgt").await;

    srv.exec("DELETE FROM items WHERE k = 'gone'")
        .await
        .expect("delete on the clone");

    assert_eq!(rows(&srv, "SELECT v FROM items").await, one("y"));
    assert!(
        rows(&srv, "SELECT v FROM items WHERE k = 'gone'")
            .await
            .is_empty(),
        "the deleted row reads as absent"
    );
    srv.graceful_shutdown().await;
}

/// A KV body `id` shaped like a document surrogate is no surrogate: a
/// surrogate tombstone of the same value hides nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kv_body_id_shaped_like_a_surrogate_is_never_tombstoned() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &["CREATE DATABASE nks_src", "USE DATABASE nks_src", ITEMS],
    )
    .await;
    native_put(
        &srv,
        "nks_src",
        "row42",
        serde_json::json!({ "id": "0000002a", "v": "x" }),
    )
    .await;
    clone_into(&srv, "nks_src", "nks_tgt").await;

    let catalog = srv.shared.credentials.catalog();
    let clone_db = catalog
        .get_database_id_by_name("nks_tgt")
        .expect("read the clone database")
        .expect("the clone database exists");
    let target_key = nodedb_types::QualifiedCollection::new(clone_db, "items")
        .as_str()
        .to_owned();
    catalog
        .put_clone_tombstone(&target_key, 0x2a)
        .expect("record a surrogate tombstone");

    assert_eq!(rows(&srv, "SELECT v FROM items").await, one("x"));
    assert_eq!(
        rows(&srv, "SELECT v FROM items WHERE k = 'row42'").await,
        one("x")
    );
    srv.graceful_shutdown().await;
}

/// A clone read of a KV scan sorts, cuts and computes over the merged rows
/// of both sides.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clone_kv_scan_sorts_and_cuts_the_merged_rows() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE DATABASE nko_src",
            "USE DATABASE nko_src",
            "CREATE COLLECTION nums (key STRING PRIMARY KEY, n INT) WITH (engine='kv')",
            "INSERT INTO nums (key, n) VALUES ('a', 1)",
            "INSERT INTO nums (key, n) VALUES ('b', 2)",
            "INSERT INTO nums (key, n) VALUES ('c', 3)",
        ],
    )
    .await;
    clone_into(&srv, "nko_src", "nko_tgt").await;
    exec_all(
        &srv,
        &[
            "UPDATE nums SET n = 10 WHERE key = 'a'",
            "INSERT INTO nums (key, n) VALUES ('d', 4)",
        ],
    )
    .await;

    let pair = |k: &str, d: &str| vec![k.to_string(), d.to_string()];
    assert_eq!(
        rows(
            &srv,
            "SELECT key, n * 2 AS d FROM nums ORDER BY n DESC LIMIT 3"
        )
        .await,
        vec![pair("a", "20"), pair("d", "8"), pair("c", "6")]
    );
    assert_eq!(
        rows(&srv, "SELECT n FROM nums ORDER BY key").await,
        vec![
            vec!["10".to_string()],
            vec!["2".to_string()],
            vec!["3".to_string()],
            vec!["4".to_string()],
        ]
    );
    srv.graceful_shutdown().await;
}
