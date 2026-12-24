// SPDX-License-Identifier: BUSL-1.1

//! Wire tests for KV TTL preservation across restart WAL replay. The rule is
//! the one `kv_write_preserves_ttl` states.

use super::kv_write_preserves_ttl::{create_kv, ttl_secs};
use crate::harness::TestServer;
use crate::harness::resp_client::Reply;

/// Kept TTLs from both autocommit and `BEGIN..COMMIT` survive graceful
/// shutdown and WAL replay restart.
///
/// Mutation that turns this test red: using `kv.put` (TTL-clearing) in any
/// `wal_replay_kv_{field,transfer,insert_conflict}.rs` arm drops the replayed
/// key's TTL to `-1` after restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_preserved_ttls_survive_restart_and_wal_replay() {
    let server = TestServer::start().await;
    create_kv(&server, "ttl_rst").await;

    server
        .exec(
            "INSERT INTO ttl_rst (key, gold, ttl) VALUES \
             ('r_upd', 100, 600), \
             ('r_conf', 100, 600), \
             ('r_conf0', 100, 600), \
             ('r_ups', 100, 600), \
             ('r_src', 100, 600), \
             ('r_dst', 100, 600), \
             ('i1:sw', 100, 600), \
             ('r_hset', 100, 600), \
             ('r_blk', 100, 600)",
        )
        .await
        .unwrap();

    server
        .exec("UPDATE ttl_rst SET gold = 11 WHERE key = 'r_upd'")
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO ttl_rst (key, gold) VALUES ('r_conf', 1) \
             ON CONFLICT (key) DO UPDATE SET gold = 12",
        )
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO ttl_rst (key, gold, ttl) VALUES ('r_conf0', 1, 0) \
             ON CONFLICT (key) DO UPDATE SET gold = 13",
        )
        .await
        .unwrap();
    server
        .exec("UPSERT INTO ttl_rst (key, gold) VALUES ('r_ups', 14)")
        .await
        .unwrap();
    server
        .exec("SELECT TRANSFER('ttl_rst', 'r_src', 'r_dst', 'gold', 20)")
        .await
        .unwrap();
    for sql in [
        "INSERT INTO ttl_rst (key, gold) VALUES ('g1:sw', 1)",
        "INSERT INTO ttl_rst (key, gold, ttl) VALUES ('h1:sw', 1, 600)",
        "SELECT TRANSFER_ITEM('ttl_rst', 'ttl_rst', 'sw', 'g1', 'h1')",
    ] {
        server.exec(sql).await.unwrap();
    }
    server
        .exec("SELECT TRANSFER_ITEM('ttl_rst', 'ttl_rst', 'sw', 'i1', 'j1')")
        .await
        .unwrap();

    let mut resp = server.resp_session("ttl_rst_pre", "ttl_rst").await;
    assert_eq!(
        resp.cmd(&["HSET", "r_hset", "gold", "15"]).await,
        Reply::Integer(0)
    );
    drop(resp);

    server.exec("BEGIN").await.unwrap();
    server
        .exec("UPDATE ttl_rst SET gold = 16 WHERE key = 'r_blk'")
        .await
        .unwrap();
    server.exec("COMMIT").await.unwrap();

    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path(dir).await;

    let mut resp_after = server.resp_session("ttl_rst_post", "ttl_rst").await;
    for k in [
        "r_upd", "r_conf", "r_ups", "r_src", "r_dst", "j1:sw", "r_hset", "r_blk",
    ] {
        let t = ttl_secs(&mut resp_after, k).await;
        assert!(
            (1..=600).contains(&t),
            "restarted key '{k}' must keep TTL in 1..=600, got {t}"
        );
    }
    assert_eq!(ttl_secs(&mut resp_after, "r_conf0").await, -1);
    assert_eq!(
        ttl_secs(&mut resp_after, "h1:sw").await,
        -1,
        "a permanent item gives a permanent destination"
    );
    assert_eq!(ttl_secs(&mut resp_after, "i1:sw").await, -2);
    assert_eq!(
        server
            .query_text("SELECT gold FROM ttl_rst WHERE key = 'r_dst'")
            .await
            .unwrap(),
        vec!["120".to_string()]
    );
}

/// A `TRANSFER` from a short-TTL source to a persistent destination keeps its
/// credit across restart even when the source key's kept TTL expires before
/// recovery runs.
///
/// Mutation that turns this test red: judging expiry in `wal_replay/kv.rs`
/// with recovery-time `current_ms()` instead of the record's `system_ordinal`
/// instant skips `kv_transfer` during replay and leaves `dst` at `10` instead
/// of `35`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_transfer_credit_survives_restart_after_short_source_ttl_expires() {
    let server = TestServer::start().await;
    create_kv(&server, "ttl_xfer_exp").await;

    server
        .exec("INSERT INTO ttl_xfer_exp (key, gold, ttl) VALUES ('src', 100, 1)")
        .await
        .unwrap();
    server
        .exec("INSERT INTO ttl_xfer_exp (key, gold) VALUES ('dst', 10)")
        .await
        .unwrap();
    server
        .exec("SELECT TRANSFER('ttl_xfer_exp', 'src', 'dst', 'gold', 25)")
        .await
        .unwrap();

    // Wait for the source key's kept 1s TTL to elapse before restarting.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path(dir).await;

    assert!(
        server
            .query_text("SELECT gold FROM ttl_xfer_exp WHERE key = 'src'")
            .await
            .unwrap()
            .is_empty(),
        "expired source key must not be readable after restart"
    );
    assert_eq!(
        server
            .query_text("SELECT gold FROM ttl_xfer_exp WHERE key = 'dst'")
            .await
            .unwrap(),
        vec!["35".to_string()],
        "destination credit from TRANSFER must survive replay after source TTL expired"
    );
}
