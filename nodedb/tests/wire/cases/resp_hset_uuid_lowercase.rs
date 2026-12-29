// SPDX-License-Identifier: BUSL-1.1

//! RESP `HSET` into a KV collection with a declared `UUID` column stores the
//! canonical lowercase UUID (matching SQL `INSERT`), reads back in lower case
//! via both SQL and RESP `HGET`, and rejects invalid UUID text.

use crate::harness::TestServer;
use crate::harness::resp_client::Reply;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resp_hset_stores_uuid_in_canonical_lowercase() {
    let srv = TestServer::start().await;
    srv.exec("CREATE COLLECTION kv_uuid_hset (id TEXT PRIMARY KEY, u UUID) WITH (engine='kv')")
        .await
        .expect("create kv_uuid_hset");

    let upper = "550E8400-E29B-41D4-A716-446655440000";
    let lower = "550e8400-e29b-41d4-a716-446655440000";

    srv.exec(&format!(
        "INSERT INTO kv_uuid_hset (id, u) VALUES ('sql', UUID '{upper}')"
    ))
    .await
    .expect("sql insert uppercase uuid");

    let mut resp = srv.resp_session("kv_uuid_user", "kv_uuid_hset").await;

    let set = resp.cmd(&["HSET", "hash", "u", upper]).await;
    assert!(!set.is_error(), "HSET failed: {set:?}");

    // Both SQL and RESP HGET see canonical lowercase UUID for both rows.
    let rows = srv
        .query_rows("SELECT id, u FROM kv_uuid_hset ORDER BY id")
        .await
        .expect("read uuids via SQL");
    assert_eq!(rows, vec![vec!["hash", lower], vec!["sql", lower]]);

    let hget_hash = resp.cmd(&["HGET", "hash", "u"]).await;
    assert_eq!(
        hget_hash,
        Reply::Bulk(Some(lower.to_string())),
        "HGET on HSET row must return canonical lowercase UUID"
    );
    let hget_sql = resp.cmd(&["HGET", "sql", "u"]).await;
    assert_eq!(
        hget_sql,
        Reply::Bulk(Some(lower.to_string())),
        "HGET on SQL-inserted row must return canonical lowercase UUID"
    );

    let bad = resp.cmd(&["HSET", "hash", "u", "not-a-uuid"]).await;
    assert!(bad.is_error(), "invalid UUID must be refused: {bad:?}");
}
