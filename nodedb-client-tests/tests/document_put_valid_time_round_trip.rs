// SPDX-License-Identifier: BUSL-1.1

//! `NodeDbRemote::document_put_with_valid_time` against a real server.
//!
//! The put is the `document_put` replace, and its INSERT names
//! `_ts_valid_from` / `_ts_valid_until` as bound parameters. The server
//! planner applies the valid-time rule an INSERT follows. Each refusal
//! carries the SQLSTATE of its class and leaves no row behind.

use nodedb_client::{Document, NodeDb, NodeDbRemote, Value};
use nodedb_test_support::pgwire_harness::TestServer;

async fn remote(server: &TestServer) -> NodeDbRemote {
    let conn_str = format!(
        "host=127.0.0.1 port={} user=nodedb dbname=default",
        server.pg_port
    );
    NodeDbRemote::connect(&conn_str)
        .await
        .expect("pgwire connect to harness must succeed")
}

async fn sql(remote: &NodeDbRemote, statement: &str) {
    remote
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
async fn ids(remote: &NodeDbRemote, collection: &str, scope: &str) -> Vec<String> {
    let statement = format!("SELECT id FROM {collection} {scope}");
    let result = remote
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

/// Refuse the put of `id` with `bounds`, naming `sqlstate` and `fragment`.
async fn expect_refused(
    remote: &NodeDbRemote,
    collection: &str,
    id: &str,
    bounds: (Option<i64>, Option<i64>),
    sqlstate: &str,
    fragment: &str,
) {
    let err = remote
        .document_put_with_valid_time(collection, document(id), bounds.0, bounds.1)
        .await
        .expect_err("the put is refused");
    let message = err.to_string();
    assert!(
        message.contains(&format!("SQLSTATE {sqlstate}")),
        "{collection}/{id} {bounds:?}: expected SQLSTATE {sqlstate}, got {message}"
    );
    assert!(
        message.contains(fragment),
        "{collection}/{id} {bounds:?}: expected '{fragment}' in {message}"
    );
    assert!(
        ids(remote, collection, "")
            .await
            .iter()
            .all(|got| got != id),
        "{collection}/{id} {bounds:?}: a refused put writes no row"
    );
}

#[tokio::test]
async fn a_bounded_put_is_valid_inside_its_interval_only() {
    let server = TestServer::start().await;
    let remote = remote(&server).await;
    sql(&remote, "CREATE COLLECTION vt_docs WITH (bitemporal=true)").await;

    remote
        .document_put_with_valid_time("vt_docs", document("d1"), Some(100), Some(200))
        .await
        .expect("put valid over [100, 200)");

    assert_eq!(
        ids(&remote, "vt_docs", "AS OF VALID TIME 150").await,
        ["d1"]
    );
    assert!(
        ids(&remote, "vt_docs", "AS OF VALID TIME 250")
            .await
            .is_empty()
    );
    assert!(
        ids(&remote, "vt_docs", "AS OF VALID TIME 99")
            .await
            .is_empty()
    );
    assert!(
        ids(&remote, "vt_docs", "AS OF VALID TIME 200")
            .await
            .is_empty(),
        "the interval is closed-open"
    );

    server.graceful_shutdown().await;
}

#[tokio::test]
async fn a_put_without_bounds_is_valid_for_all_time() {
    let server = TestServer::start().await;
    let remote = remote(&server).await;
    sql(&remote, "CREATE COLLECTION vt_docs WITH (bitemporal=true)").await;

    remote
        .document_put_with_valid_time("vt_docs", document("d1"), None, None)
        .await
        .expect("put without bounds");

    assert_eq!(ids(&remote, "vt_docs", "AS OF VALID TIME 0").await, ["d1"]);
    assert_eq!(
        ids(
            &remote,
            "vt_docs",
            &format!("AS OF VALID TIME {}", i64::MAX - 1)
        )
        .await,
        ["d1"]
    );

    server.graceful_shutdown().await;
}

#[tokio::test]
async fn an_until_alone_or_an_empty_interval_is_refused() {
    let server = TestServer::start().await;
    let remote = remote(&server).await;
    sql(&remote, "CREATE COLLECTION vt_docs WITH (bitemporal=true)").await;

    expect_refused(
        &remote,
        "vt_docs",
        "until_only",
        (None, Some(200)),
        "42601",
        "_ts_valid_until",
    )
    .await;
    for (id, bounds) in [("same", (200, 200)), ("reversed", (200, 100))] {
        expect_refused(
            &remote,
            "vt_docs",
            id,
            (Some(bounds.0), Some(bounds.1)),
            "22000",
            "empty interval",
        )
        .await;
    }

    server.graceful_shutdown().await;
}

#[tokio::test]
async fn a_collection_without_valid_time_refuses_a_bound() {
    let server = TestServer::start().await;
    let remote = remote(&server).await;
    sql(&remote, "CREATE COLLECTION plain_docs").await;

    expect_refused(
        &remote,
        "plain_docs",
        "d1",
        (Some(100), Some(200)),
        "42601",
        "bitemporal",
    )
    .await;

    remote
        .document_put_with_valid_time("plain_docs", document("d2"), None, None)
        .await
        .expect("a put without bounds is a plain put");
    assert_eq!(ids(&remote, "plain_docs", "").await, ["d2"]);

    server.graceful_shutdown().await;
}

/// A bitemporal CRDT collection takes the bounds. Its CRDT row write
/// carries the interval beside the row.
#[tokio::test]
async fn a_crdt_collection_takes_a_bound() {
    let server = TestServer::start().await;
    let remote = remote(&server).await;
    sql(
        &remote,
        "CREATE COLLECTION crdt_docs (id TEXT PRIMARY KEY, body TEXT) \
         WITH (crdt='true', bitemporal=true)",
    )
    .await;

    remote
        .document_put_with_valid_time("crdt_docs", document("d1"), Some(100), Some(200))
        .await
        .expect("a CRDT collection takes the bounds");
    assert_eq!(
        ids(&remote, "crdt_docs", "AS OF VALID TIME 150").await,
        ["d1"]
    );
    assert!(
        ids(&remote, "crdt_docs", "AS OF VALID TIME 250")
            .await
            .is_empty(),
        "the interval ends at 200"
    );

    server.graceful_shutdown().await;
}
