// SPDX-License-Identifier: BUSL-1.1

//! `NativeClient::document_put_with_valid_time` against a real server.
//!
//! The bounds travel as typed `PointPut` fields. The server applies the
//! valid-time rule an INSERT row follows. Each refusal carries a typed
//! error code and leaves no row behind.

use nodedb_client::native::pool::PoolConfig;
use nodedb_client::{Document, NativeClient, NodeDb, Value};
use nodedb_test_support::pgwire_harness::TestServer;
use nodedb_types::error::ErrorCode;

fn native(server: &TestServer) -> NativeClient {
    NativeClient::new(PoolConfig::new(
        format!("127.0.0.1:{}", server.native_port),
        nodedb_types::protocol::AuthMethod::Trust {
            username: "nodedb".into(),
        },
    ))
}

async fn sql(client: &NativeClient, statement: &str) {
    client
        .execute_sql(statement, &[])
        .await
        .unwrap_or_else(|e| panic!("{statement}: {e}"));
}

fn document(id: &str) -> Document {
    let mut doc = Document::new(id);
    doc.set("body", Value::String(format!("body of {id}")));
    doc
}

/// The ids `SELECT` reads from `collection` under `scope`.
async fn ids(client: &NativeClient, collection: &str, scope: &str) -> Vec<String> {
    let statement = format!("SELECT id FROM {collection} {scope}");
    let result = client
        .execute_sql(&statement, &[])
        .await
        .unwrap_or_else(|e| panic!("{statement}: {e}"));
    let mut ids: Vec<String> = result
        .rows
        .into_iter()
        .map(|row| match row.into_iter().next() {
            Some(Value::String(id)) => id,
            other => panic!("{statement}: id cell is {other:?}"),
        })
        .collect();
    ids.sort();
    ids
}

/// Refuse the put of `doc` with `bounds`, with `code` and a message naming
/// `fragment`.
async fn expect_refused(
    client: &NativeClient,
    collection: &str,
    doc: Document,
    bounds: (Option<i64>, Option<i64>),
    code: ErrorCode,
    fragment: &str,
) {
    let id = doc.id.clone();
    let err = client
        .document_put_with_valid_time(collection, doc, bounds.0, bounds.1)
        .await
        .expect_err("the put is refused");
    assert_eq!(
        err.code(),
        code,
        "{collection}/{id} {bounds:?}: expected {code:?}, got {err} ({:?})",
        err.details()
    );
    assert!(
        !err.is_internal(),
        "{collection}/{id} {bounds:?}: a refusal is never internal: {err}"
    );
    let message = err.to_string();
    assert!(
        message.contains(fragment),
        "{collection}/{id} {bounds:?}: expected '{fragment}' in {message}"
    );
    assert!(
        ids(client, collection, "")
            .await
            .iter()
            .all(|got| *got != id),
        "{collection}/{id} {bounds:?}: a refused put writes no row"
    );
}

#[tokio::test]
async fn a_bounded_put_is_valid_inside_its_interval_only() {
    let server = TestServer::start().await;
    let client = native(&server);
    sql(&client, "CREATE COLLECTION nvt_docs WITH (bitemporal=true)").await;

    client
        .document_put_with_valid_time("nvt_docs", document("d1"), Some(100), Some(200))
        .await
        .expect("put valid over [100, 200)");

    assert_eq!(
        ids(&client, "nvt_docs", "AS OF VALID TIME 150").await,
        ["d1"]
    );
    assert!(
        ids(&client, "nvt_docs", "AS OF VALID TIME 250")
            .await
            .is_empty()
    );
    assert!(
        ids(&client, "nvt_docs", "AS OF VALID TIME 200")
            .await
            .is_empty(),
        "the interval is closed-open"
    );

    server.graceful_shutdown().await;
}

#[tokio::test]
async fn a_put_without_bounds_is_valid_for_all_time() {
    let server = TestServer::start().await;
    let client = native(&server);
    sql(&client, "CREATE COLLECTION nvt_docs WITH (bitemporal=true)").await;

    client
        .document_put_with_valid_time("nvt_docs", document("d1"), None, None)
        .await
        .expect("put without bounds");

    assert_eq!(ids(&client, "nvt_docs", "AS OF VALID TIME 0").await, ["d1"]);
    assert_eq!(
        ids(
            &client,
            "nvt_docs",
            &format!("AS OF VALID TIME {}", i64::MAX - 1)
        )
        .await,
        ["d1"]
    );

    server.graceful_shutdown().await;
}

/// A put replaces the whole document, its interval included. A plain put
/// over a bounded row leaves it valid for all time, as the pgwire client's
/// replace does.
#[tokio::test]
async fn a_plain_put_over_a_bounded_row_is_valid_for_all_time() {
    let server = TestServer::start().await;
    let client = native(&server);
    sql(&client, "CREATE COLLECTION nvt_docs WITH (bitemporal=true)").await;

    client
        .document_put_with_valid_time("nvt_docs", document("d1"), Some(100), Some(200))
        .await
        .expect("put valid over [100, 200)");
    client
        .document_put("nvt_docs", document("d1"))
        .await
        .expect("plain put over the bounded row");

    assert_eq!(ids(&client, "nvt_docs", "AS OF VALID TIME 0").await, ["d1"]);
    assert_eq!(
        ids(&client, "nvt_docs", "AS OF VALID TIME 250").await,
        ["d1"]
    );

    server.graceful_shutdown().await;
}

#[tokio::test]
async fn an_until_alone_or_an_empty_interval_is_refused() {
    let server = TestServer::start().await;
    let client = native(&server);
    sql(&client, "CREATE COLLECTION nvt_docs WITH (bitemporal=true)").await;

    expect_refused(
        &client,
        "nvt_docs",
        document("until_only"),
        (None, Some(200)),
        ErrorCode::BAD_REQUEST,
        "_ts_valid_until",
    )
    .await;
    for (id, bounds) in [("same", (200, 200)), ("reversed", (200, 100))] {
        expect_refused(
            &client,
            "nvt_docs",
            document(id),
            (Some(bounds.0), Some(bounds.1)),
            ErrorCode::DATA_EXCEPTION,
            "empty interval",
        )
        .await;
    }

    server.graceful_shutdown().await;
}

#[tokio::test]
async fn a_collection_without_valid_time_refuses_a_bound() {
    let server = TestServer::start().await;
    let client = native(&server);
    sql(&client, "CREATE COLLECTION nplain_docs").await;

    expect_refused(
        &client,
        "nplain_docs",
        document("d1"),
        (Some(100), Some(200)),
        ErrorCode::BAD_REQUEST,
        "bitemporal",
    )
    .await;

    client
        .document_put_with_valid_time("nplain_docs", document("d2"), None, None)
        .await
        .expect("a put without bounds is a plain put");
    assert_eq!(ids(&client, "nplain_docs", "").await, ["d2"]);

    server.graceful_shutdown().await;
}

/// A put into a CRDT collection is a CRDT row write. Its interval rides
/// beside the row, and the row lives in the collection's Loro document, so
/// a later SQL UPDATE merges into the fields the put wrote.
#[tokio::test]
async fn a_crdt_collection_takes_a_bound_on_its_row_write() {
    let server = TestServer::start().await;
    let client = native(&server);
    sql(
        &client,
        "CREATE COLLECTION ncrdt_docs (id TEXT PRIMARY KEY, body TEXT, tag TEXT) \
         WITH (crdt='true', bitemporal=true)",
    )
    .await;

    client
        .document_put_with_valid_time("ncrdt_docs", document("d1"), Some(100), Some(200))
        .await
        .expect("a CRDT collection takes the bounds");
    assert_eq!(
        ids(&client, "ncrdt_docs", "AS OF VALID TIME 150").await,
        ["d1"]
    );
    assert!(
        ids(&client, "ncrdt_docs", "AS OF VALID TIME 250")
            .await
            .is_empty(),
        "the interval ends at 200"
    );

    let mut tagged = document("d2");
    tagged.set("tag", Value::String("kept".into()));
    client
        .document_put_with_valid_time("ncrdt_docs", tagged, None, None)
        .await
        .expect("a put without bounds");
    sql(
        &client,
        "UPDATE ncrdt_docs SET body = 'changed' WHERE id = 'd2'",
    )
    .await;
    let result = client
        .execute_sql("SELECT tag FROM ncrdt_docs WHERE id = 'd2'", &[])
        .await
        .expect("read the merged row");
    let tags: Vec<Value> = result
        .rows
        .into_iter()
        .filter_map(|row| row.into_iter().next())
        .collect();
    assert_eq!(
        tags,
        [Value::String("kept".into())],
        "the UPDATE merges into the row the put wrote in the Loro document"
    );

    server.graceful_shutdown().await;
}

#[tokio::test]
async fn a_document_naming_a_valid_time_field_is_refused_with_a_bound() {
    let server = TestServer::start().await;
    let client = native(&server);
    sql(&client, "CREATE COLLECTION nvt_docs WITH (bitemporal=true)").await;

    let mut doc = document("d1");
    doc.set("_ts_valid_from", Value::Integer(100));
    expect_refused(
        &client,
        "nvt_docs",
        doc,
        (Some(100), Some(200)),
        ErrorCode::BAD_REQUEST,
        "_ts_valid_from",
    )
    .await;

    server.graceful_shutdown().await;
}
