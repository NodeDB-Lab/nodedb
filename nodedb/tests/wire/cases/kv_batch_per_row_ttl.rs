// SPDX-License-Identifier: BUSL-1.1

//! Regression tests for GitHub issue `#574`: multi-row KV `INSERT`/`UPSERT`
//! must apply each row's own `ttl` rather than collapsing one scalar TTL across
//! the whole batch.

use crate::harness::TestServer;
use crate::harness::resp_client::Reply;

async fn ttl_secs(resp: &mut crate::harness::resp_client::RespClient, key: &str) -> i64 {
    match resp.cmd(&["TTL", key]).await {
        Reply::Integer(n) => n,
        other => panic!("expected Integer TTL reply for '{key}', got {other:?}"),
    }
}

async fn create_kv(server: &TestServer, name: &str) {
    server
        .exec(&format!(
            "CREATE COLLECTION {name} (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')"
        ))
        .await
        .unwrap();
}

/// Multi-row `INSERT` with `(60, NULL, 120)` gives each row its own TTL,
/// survives restart WAL replay with the per-row TTLs intact, and expires
/// short-TTL rows without expiring `NULL` or longer-TTL rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_row_kv_insert_applies_per_row_ttl_and_survives_restart() {
    let server = TestServer::start().await;
    create_kv(&server, "ttl_values").await;

    server
        .exec(
            "INSERT INTO ttl_values (key, value, ttl) VALUES \
             ('k1', 'v1', 60), \
             ('k2', 'v2', NULL), \
             ('k3', 'v3', 120)",
        )
        .await
        .unwrap();

    let mut resp = server.resp_session("ttl_user_values", "ttl_values").await;
    let t1 = ttl_secs(&mut resp, "k1").await;
    let t2 = ttl_secs(&mut resp, "k2").await;
    let t3 = ttl_secs(&mut resp, "k3").await;
    assert!((1..=60).contains(&t1), "k1 TTL must be in 1..=60, got {t1}");
    assert_eq!(t2, -1, "k2 with NULL ttl must be persistent (-1), got {t2}");
    assert!(
        (61..=120).contains(&t3),
        "k3 TTL must be in 61..=120, got {t3}"
    );

    // Restart and confirm WAL replay preserves per-row TTLs and persistence.
    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path(dir).await;

    let mut resp_after = server
        .resp_session("ttl_user_values_after", "ttl_values")
        .await;
    let a1 = ttl_secs(&mut resp_after, "k1").await;
    let a2 = ttl_secs(&mut resp_after, "k2").await;
    let a3 = ttl_secs(&mut resp_after, "k3").await;
    assert!(
        (1..=60).contains(&a1),
        "k1 TTL after restart must remain in 1..=60, got {a1}"
    );
    assert_eq!(
        a2, -1,
        "k2 after restart must remain persistent (-1), got {a2}"
    );
    assert!(
        (61..=120).contains(&a3),
        "k3 TTL after restart must remain in 61..=120, got {a3}"
    );

    // Short-TTL row in a mixed batch expires while NULL and 120s rows stay live.
    server
        .exec(
            "INSERT INTO ttl_values (key, value, ttl) VALUES \
             ('short', 'gone', 1), \
             ('perm', 'stay', NULL), \
             ('long', 'stay', 120)",
        )
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    assert!(
        server
            .query_text("SELECT value FROM ttl_values WHERE key = 'short'")
            .await
            .unwrap()
            .is_empty(),
        "short-TTL row must expire"
    );
    assert_eq!(
        server
            .query_text("SELECT value FROM ttl_values WHERE key = 'perm'")
            .await
            .unwrap(),
        vec!["stay".to_string()]
    );
    assert_eq!(
        server
            .query_text("SELECT value FROM ttl_values WHERE key = 'long'")
            .await
            .unwrap(),
        vec!["stay".to_string()]
    );
}

/// Object-literal array `INSERT INTO coll [{ttl: 10}, {}, {ttl: 120}]`
/// assigns per-row TTLs (omitted `ttl` = persistent).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_row_kv_object_literal_array_applies_per_row_ttl() {
    let server = TestServer::start().await;
    create_kv(&server, "ttl_objarr").await;

    server
        .exec(
            "INSERT INTO ttl_objarr [\
             { key: 'o1', value: 'v1', ttl: 10 }, \
             { key: 'o2', value: 'v2' }, \
             { key: 'o3', value: 'v3', ttl: 120 }\
             ]",
        )
        .await
        .unwrap();

    let mut resp = server.resp_session("ttl_user_objarr", "ttl_objarr").await;
    let t1 = ttl_secs(&mut resp, "o1").await;
    let t2 = ttl_secs(&mut resp, "o2").await;
    let t3 = ttl_secs(&mut resp, "o3").await;
    assert!((1..=10).contains(&t1), "o1 TTL must be in 1..=10, got {t1}");
    assert_eq!(
        t2, -1,
        "o2 with omitted ttl must be persistent (-1), got {t2}"
    );
    assert!(
        (61..=120).contains(&t3),
        "o3 TTL must be in 61..=120, got {t3}"
    );
}

/// Multi-row `INSERT` inside `BEGIN ... COMMIT` preserves per-row TTLs across
/// transaction staging and commit (including after WAL replay restart).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_row_kv_insert_in_transaction_preserves_per_row_ttl() {
    let server = TestServer::start().await;
    create_kv(&server, "ttl_txn").await;

    server.exec("BEGIN").await.unwrap();
    server
        .exec(
            "INSERT INTO ttl_txn (key, value, ttl) VALUES \
             ('t1', 'v1', 60), \
             ('t2', 'v2', NULL), \
             ('t3', 'v3', 120)",
        )
        .await
        .unwrap();
    server.exec("COMMIT").await.unwrap();

    let mut resp = server.resp_session("ttl_user_txn", "ttl_txn").await;
    let t1 = ttl_secs(&mut resp, "t1").await;
    let t2 = ttl_secs(&mut resp, "t2").await;
    let t3 = ttl_secs(&mut resp, "t3").await;
    assert!((1..=60).contains(&t1), "t1 TTL must be in 1..=60, got {t1}");
    assert_eq!(t2, -1, "t2 with NULL ttl must be persistent (-1), got {t2}");
    assert!(
        (61..=120).contains(&t3),
        "t3 TTL must be in 61..=120, got {t3}"
    );

    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path(dir).await;

    let mut resp_after = server.resp_session("ttl_user_txn_after", "ttl_txn").await;
    assert!((1..=60).contains(&ttl_secs(&mut resp_after, "t1").await));
    assert_eq!(ttl_secs(&mut resp_after, "t2").await, -1);
    assert!((61..=120).contains(&ttl_secs(&mut resp_after, "t3").await));
}

/// Multi-row `INSERT ... ON CONFLICT DO NOTHING` and `ON CONFLICT (key) DO UPDATE`
/// apply each kept/updated row's own TTL.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_row_kv_on_conflict_applies_per_row_ttl() {
    let server = TestServer::start().await;
    create_kv(&server, "ttl_conflict").await;

    // Seed persistent rows 'existing_skip' and 'existing_upd'.
    server
        .exec(
            "INSERT INTO ttl_conflict (key, value) VALUES \
             ('existing_skip', 'orig_skip'), \
             ('existing_upd', 'orig_upd')",
        )
        .await
        .unwrap();

    // ON CONFLICT DO NOTHING: 'existing_skip' is skipped (stays persistent),
    // while fresh rows take their own TTLs.
    server
        .exec(
            "INSERT INTO ttl_conflict (key, value, ttl) VALUES \
             ('existing_skip', 'ignored', 10), \
             ('new_60', 'v1', 60), \
             ('new_perm', 'v2', NULL), \
             ('new_120', 'v3', 120) \
             ON CONFLICT DO NOTHING",
        )
        .await
        .unwrap();

    let mut resp = server
        .resp_session("ttl_user_conflict", "ttl_conflict")
        .await;
    assert_eq!(
        ttl_secs(&mut resp, "existing_skip").await,
        -1,
        "skipped conflict row must stay persistent"
    );
    assert!((1..=60).contains(&ttl_secs(&mut resp, "new_60").await));
    assert_eq!(ttl_secs(&mut resp, "new_perm").await, -1);
    assert!((61..=120).contains(&ttl_secs(&mut resp, "new_120").await));

    // ON CONFLICT (key) DO UPDATE: 'existing_upd' gets updated value and 60s TTL,
    // 'upd_perm' stays persistent, 'upd_120' gets 120s TTL.
    server
        .exec(
            "INSERT INTO ttl_conflict (key, value, ttl) VALUES \
             ('existing_upd', 'merged', 60), \
             ('upd_perm', 'p', NULL), \
             ('upd_120', 'l', 120) \
             ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
        )
        .await
        .unwrap();

    assert_eq!(
        server
            .query_text("SELECT value FROM ttl_conflict WHERE key = 'existing_upd'")
            .await
            .unwrap(),
        vec!["merged".to_string()]
    );
    assert!((1..=60).contains(&ttl_secs(&mut resp, "existing_upd").await));
    assert_eq!(ttl_secs(&mut resp, "upd_perm").await, -1);
    assert!((61..=120).contains(&ttl_secs(&mut resp, "upd_120").await));
}
