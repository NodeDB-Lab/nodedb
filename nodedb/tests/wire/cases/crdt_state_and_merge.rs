// SPDX-License-Identifier: BUSL-1.1

//! Wire tests for `crdt_state`, `crdt_apply`, and `CRDT MERGE INTO`.

use std::collections::HashMap;

use crate::harness::TestServer;

async fn exec_ok(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("query failed: {e}\nsql: {sql}"));
}

async fn read_crdt_state(server: &TestServer, collection: &str, doc_id: &str) -> String {
    let rows = server
        .query_text(&format!("SELECT crdt_state('{collection}', '{doc_id}')"))
        .await
        .unwrap_or_else(|e| panic!("crdt_state('{collection}', '{doc_id}') failed: {e}"));
    assert_eq!(
        rows.len(),
        1,
        "expected one crdt_state row for ({collection}, {doc_id}), got {rows:?}"
    );
    rows.into_iter().next().unwrap_or_default()
}

async fn read_named_row(
    server: &TestServer,
    collection: &str,
    doc_id: &str,
) -> HashMap<String, String> {
    let rows = server
        .query_named_rows(&format!("SELECT * FROM {collection} WHERE id = '{doc_id}'"))
        .await
        .unwrap_or_else(|e| panic!("read {collection}/{doc_id} failed: {e}"));
    assert_eq!(
        rows.len(),
        1,
        "expected one row for ({collection}, {doc_id}), got {rows:?}"
    );
    rows.into_iter().next().unwrap_or_default()
}

fn contains_subslice(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty() && haystack.windows(needle.len()).any(|w| w == needle)
}

fn assert_lowercase_hex(label: &str, value: &str) -> Vec<u8> {
    assert!(!value.is_empty(), "{label} must be non-empty");
    assert!(
        !value.contains('\0') && !value.contains('\u{FFFD}'),
        "{label} must not contain NUL or replacement chars: {value:?}"
    );
    assert!(
        value.len().is_multiple_of(2),
        "{label} must have even hex length, got {}: {value:?}",
        value.len()
    );
    assert!(
        value.chars().all(|c| matches!(c, '0'..='9' | 'a'..='f')),
        "{label} must be lowercase ASCII hex, got: {value:?}"
    );
    hex::decode(value)
        .unwrap_or_else(|e| panic!("{label} must decode as valid hex ({e}): {value:?}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crdt_state_returns_per_document_hex_isolated_from_siblings() {
    let server = TestServer::start().await;
    exec_ok(
        &server,
        "CREATE COLLECTION notes (id TEXT PRIMARY KEY, title TEXT, body TEXT) WITH (crdt=true)",
    )
    .await;
    exec_ok(
        &server,
        "INSERT INTO notes (id, title, body) VALUES ('a', 'Alpha', 'first note')",
    )
    .await;
    exec_ok(
        &server,
        "INSERT INTO notes (id, title, body) VALUES ('b', 'Beta', 'second note')",
    )
    .await;
    exec_ok(
        &server,
        "INSERT INTO notes (id, title, body) VALUES ('d', 'Delta', 'fourth')",
    )
    .await;

    let hex_a = read_crdt_state(&server, "notes", "a").await;
    let hex_b = read_crdt_state(&server, "notes", "b").await;

    let bytes_a = assert_lowercase_hex("crdt_state('notes', 'a')", &hex_a);
    let _bytes_b = assert_lowercase_hex("crdt_state('notes', 'b')", &hex_b);
    assert_ne!(
        hex_a, hex_b,
        "distinct documents must return distinct state"
    );
    assert!(
        !contains_subslice(&bytes_a, b"second note"),
        "doc 'a' state must not contain sibling 'b' payload"
    );
    assert!(
        !contains_subslice(&bytes_a, b"fourth"),
        "doc 'a' state must not contain sibling 'd' payload"
    );

    exec_ok(
        &server,
        "UPDATE notes SET body = 'fourth edited' WHERE id = 'd'",
    )
    .await;
    let hex_a_after = read_crdt_state(&server, "notes", "a").await;
    assert_eq!(
        hex_a_after, hex_a,
        "doc 'a' state must remain invariant to writes on sibling 'd'"
    );

    let err = server
        .query_text("SELECT crdt_state('notes', 'missing')")
        .await
        .expect_err("crdt_state on missing document must return an error");
    assert!(
        !err.is_empty(),
        "missing document error must carry diagnostic text"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crdt_state_hex_round_trips_into_crdt_apply() {
    let server = TestServer::start().await;
    let create_notes =
        "CREATE COLLECTION notes (id TEXT PRIMARY KEY, title TEXT, body TEXT) WITH (crdt=true)";
    exec_ok(&server, create_notes).await;
    exec_ok(
        &server,
        "INSERT INTO notes (id, title, body) VALUES ('a', 'Alpha', 'first note')",
    )
    .await;

    let hex_v1 = read_crdt_state(&server, "notes", "a").await;
    exec_ok(
        &server,
        &format!("SELECT crdt_apply('notes', 'a', '{hex_v1}')"),
    )
    .await;

    exec_ok(&server, "CREATE DATABASE replica_db").await;
    exec_ok(&server, "USE DATABASE replica_db").await;
    exec_ok(&server, create_notes).await;
    exec_ok(
        &server,
        &format!("SELECT crdt_apply('notes', 'a', '{hex_v1}')"),
    )
    .await;

    let rows_v1 = server
        .query_rows("SELECT id, title, body FROM notes WHERE id = 'a'")
        .await
        .unwrap_or_else(|e| panic!("query replica_db v1 failed: {e}"));
    assert_eq!(
        rows_v1,
        vec![vec![
            "a".to_string(),
            "Alpha".to_string(),
            "first note".to_string(),
        ]]
    );

    exec_ok(&server, "USE DATABASE default").await;
    exec_ok(
        &server,
        "UPDATE notes SET body = 'updated v2' WHERE id = 'a'",
    )
    .await;
    let hex_v2 = read_crdt_state(&server, "notes", "a").await;
    assert_ne!(
        hex_v2, hex_v1,
        "subsequent update must produce a new exported state"
    );

    exec_ok(&server, "USE DATABASE replica_db").await;
    exec_ok(
        &server,
        &format!("SELECT crdt_apply('notes', 'a', '{hex_v2}')"),
    )
    .await;

    let rows_v2 = server
        .query_rows("SELECT id, title, body FROM notes WHERE id = 'a'")
        .await
        .unwrap_or_else(|e| panic!("query replica_db v2 failed: {e}"));
    assert_eq!(
        rows_v2,
        vec![vec![
            "a".to_string(),
            "Alpha".to_string(),
            "updated v2".to_string(),
        ]]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crdt_apply_rejects_invalid_hex() {
    let server = TestServer::start().await;
    exec_ok(
        &server,
        "CREATE COLLECTION notes (id TEXT PRIMARY KEY, title TEXT, body TEXT) WITH (crdt=true)",
    )
    .await;

    let err = server
        .exec("SELECT crdt_apply('notes', 'a', 'not-valid-hex!')")
        .await
        .expect_err("invalid hex must be rejected");
    let lower = err.to_ascii_lowercase();
    assert!(
        err.contains("22023") || lower.contains("hex"),
        "expected SQLSTATE 22023 or invalid-hex error, got: {err}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crdt_merge_merges_source_into_existing_and_missing_targets() {
    let server = TestServer::start().await;
    exec_ok(
        &server,
        "CREATE COLLECTION notes WITH (engine='document_schemaless', crdt=true)",
    )
    .await;
    exec_ok(
        &server,
        "INSERT INTO notes (id, title, body, tag) VALUES ('a', 'Alpha', 'from a', 'shared')",
    )
    .await;
    exec_ok(
        &server,
        "INSERT INTO notes (id, title, extra) VALUES ('b', 'Beta', 'keep-b')",
    )
    .await;

    exec_ok(&server, "CRDT MERGE INTO notes FROM 'a' TO 'b'").await;

    let row_b = read_named_row(&server, "notes", "b").await;
    assert_eq!(row_b.get("title").map(String::as_str), Some("Alpha"));
    assert_eq!(row_b.get("body").map(String::as_str), Some("from a"));
    assert_eq!(row_b.get("extra").map(String::as_str), Some("keep-b"));

    let row_a = read_named_row(&server, "notes", "a").await;
    assert_eq!(row_a.get("title").map(String::as_str), Some("Alpha"));
    assert_eq!(row_a.get("body").map(String::as_str), Some("from a"));
    assert_eq!(row_a.get("tag").map(String::as_str), Some("shared"));
    assert_eq!(row_a.get("extra"), None);

    exec_ok(&server, "CRDT MERGE INTO notes FROM 'a' TO 'c'").await;

    let row_c = read_named_row(&server, "notes", "c").await;
    assert_eq!(row_c.get("title").map(String::as_str), Some("Alpha"));
    assert_eq!(row_c.get("body").map(String::as_str), Some("from a"));

    let err = server
        .exec("CRDT MERGE INTO notes FROM 'no_such_doc' TO 'b'")
        .await
        .expect_err("CRDT MERGE from missing source must return an error");
    assert!(
        !err.is_empty(),
        "missing source merge error must carry diagnostic text"
    );
}
