// SPDX-License-Identifier: BUSL-1.1

//! Wire regression tests for Track 4:
//! - `#678`: quoted mixed-case column names work on INSERT, SELECT, UPDATE.
//! - `#693`: `'1 hour'::interval` folds in FROM-less SELECT.
//! - `#707`: unknown/misspelled `WITH` options and timeseries `retention` fail.
//! - `#708`: KV collection-level `ttl` expires rows automatically.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quoted_mixed_case_column_round_trips() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION quoted_c (id TEXT PRIMARY KEY, \"Label\" TEXT) WITH (engine='document_strict')")
        .await
        .expect("CREATE quoted_c");
    server
        .exec("INSERT INTO quoted_c (id, \"Label\") VALUES ('a', 'x')")
        .await
        .expect("INSERT with quoted mixed-case column");
    assert_eq!(
        server
            .query_rows("SELECT \"Label\" FROM quoted_c WHERE id = 'a'")
            .await
            .expect("SELECT quoted column"),
        vec![vec!["x"]]
    );
    assert!(
        server
            .query_rows("SELECT label FROM quoted_c")
            .await
            .is_err(),
        "lowercase label must not match quoted \"Label\""
    );
    server
        .exec("UPDATE quoted_c SET \"Label\" = 'y' WHERE id = 'a'")
        .await
        .expect("UPDATE quoted mixed-case column");
    assert_eq!(
        server
            .query_rows("SELECT \"Label\" FROM quoted_c WHERE id = 'a'")
            .await
            .expect("SELECT updated quoted column"),
        vec![vec!["y"]]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fromless_interval_cast_does_not_return_null() {
    let server = TestServer::start().await;
    let rows = server
        .query_rows("SELECT '1 hour'::interval")
        .await
        .expect("SELECT '1 hour'::interval");
    assert_eq!(rows.len(), 1);
    assert_ne!(rows[0][0], "", "interval cast must not evaluate to NULL");

    let diff = server
        .query_rows("SELECT now() - '1 hour'::interval")
        .await
        .expect("SELECT now() - '1 hour'::interval");
    assert_eq!(diff.len(), 1);
    assert_ne!(diff[0][0], "", "now() - interval must not evaluate to NULL");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unknown_with_option_and_timeseries_retention_rejected() {
    let server = TestServer::start().await;
    let err = server
        .exec("CREATE COLLECTION bad_opt (id TEXT PRIMARY KEY) WITH (engin='kv')")
        .await
        .expect_err("misspelled WITH key must fail");
    assert!(
        err.contains("unknown WITH option 'engin'"),
        "unexpected error: {err}"
    );
    let ret_err = server
        .exec(
            "CREATE COLLECTION bad_ret (ts TIMESTAMP TIME_KEY, cpu FLOAT) \
             WITH (engine='timeseries', partition_by='1h', retention='90d')",
        )
        .await
        .expect_err("timeseries retention option must fail");
    assert!(
        ret_err.contains("CREATE RETENTION POLICY"),
        "unexpected error: {ret_err}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_collection_level_ttl_expires_rows() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION kv_ttl_fixed (key TEXT PRIMARY KEY, v TEXT) \
             WITH (engine='kv', ttl=INTERVAL '1 second')",
        )
        .await
        .expect("CREATE kv_ttl_fixed");
    server
        .exec("INSERT INTO kv_ttl_fixed (key, v) VALUES ('a', 'x')")
        .await
        .expect("INSERT kv_ttl_fixed");
    server
        .exec(
            "CREATE COLLECTION kv_ttl_field (key TEXT PRIMARY KEY, last_active TIMESTAMP) \
             WITH (engine='kv', ttl=last_active + INTERVAL '2 seconds')",
        )
        .await
        .expect("CREATE kv_ttl_field");
    server
        .exec("INSERT INTO kv_ttl_field (key, last_active) VALUES ('old', '2020-01-01 00:00:00')")
        .await
        .expect("INSERT kv_ttl_field");

    tokio::time::sleep(std::time::Duration::from_millis(1_300)).await;

    let fixed_rows = server
        .query_rows("SELECT key FROM kv_ttl_fixed")
        .await
        .expect("SELECT kv_ttl_fixed after expiry");
    assert!(
        fixed_rows.is_empty(),
        "fixed collection TTL row must expire, got: {fixed_rows:?}"
    );
    let field_rows = server
        .query_rows("SELECT key FROM kv_ttl_field")
        .await
        .expect("SELECT kv_ttl_field after expiry");
    assert!(
        field_rows.is_empty(),
        "past field-based collection TTL row must expire, got: {field_rows:?}"
    );
}
