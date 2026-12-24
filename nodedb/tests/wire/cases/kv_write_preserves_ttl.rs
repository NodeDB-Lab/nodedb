// SPDX-License-Identifier: BUSL-1.1

//! Wire tests for KV TTL preservation across autocommit, `BEGIN..COMMIT`,
//! and restart WAL replay.
//!
//! Rule: `UPDATE`, `INSERT ... ON CONFLICT DO UPDATE`, `UPSERT` without a
//! `ttl` (or `ttl: NULL`), RESP `HSET`, `TRANSFER`, and `TRANSFER_ITEM` keep
//! a live row's expiry when the write supplies no TTL. Supplying a positive
//! `ttl` sets it. Supplying `ttl: 0` clears it (persistent). RESP `SET`
//! without `EX`/`PX` clears it.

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
            "CREATE COLLECTION {name} (key TEXT PRIMARY KEY, gold INT) WITH (engine='kv')"
        ))
        .await
        .unwrap();
}

/// Autocommit writes keep a live row's TTL when no TTL is supplied, set a
/// supplied positive TTL, and clear the TTL on explicit `ttl: 0` or RESP `SET`.
///
/// Mutation that turns this test red: replacing `KvWriteExpiry::Preserve` with
/// `KvWriteExpiry::Clear` in `KvEngine::resolve_write_expiry` (or any caller
/// bypassing `put_with_expiry` / `live_expiry_at`) returns `-1` for every
/// kept key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_writes_preserve_ttl_in_autocommit() {
    let server = TestServer::start().await;
    create_kv(&server, "ttl_auto").await;

    server
        .exec(
            "INSERT INTO ttl_auto (key, gold, ttl) VALUES \
             ('upd_pk', 100, 600), \
             ('upd_in1', 100, 600), \
             ('upd_in2', 100, 600), \
             ('upd_scan', 100, 600), \
             ('conf1', 100, 600), \
             ('conf_null', 100, 600), \
             ('conf_zero', 100, 600), \
             ('conf_set', 100, 600), \
             ('conf_m1', 100, 600), \
             ('conf_m2', 100, 600), \
             ('ups1', 100, 600), \
             ('ups_null', 100, 600), \
             ('ups_zero', 100, 600), \
             ('ups_set', 100, 600), \
             ('ups_m_keep', 100, 600), \
             ('ups_m_zero', 100, 600), \
             ('ups_m_set', 100, 600), \
             ('xfer_src', 100, 600), \
             ('xfer_dst', 100, 600), \
             ('a1:sw', 100, 600), \
             ('c1:sw', 100, 600), \
             ('d1:sw', 100, 600), \
             ('hset_k', 100, 600), \
             ('rset_k', 100, 600)",
        )
        .await
        .unwrap();

    server
        .exec("UPDATE ttl_auto SET gold = 2 WHERE key = 'upd_pk'")
        .await
        .unwrap();
    server
        .exec("UPDATE ttl_auto SET gold = 3 WHERE key IN ('upd_in1', 'upd_in2')")
        .await
        .unwrap();
    server
        .exec("UPDATE ttl_auto SET gold = 4 WHERE gold = 100 AND key = 'upd_scan'")
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO ttl_auto (key, gold) VALUES ('conf1', 1) \
             ON CONFLICT (key) DO UPDATE SET gold = 5",
        )
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO ttl_auto (key, gold, ttl) VALUES ('conf_null', 1, NULL) \
             ON CONFLICT (key) DO UPDATE SET gold = 5",
        )
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO ttl_auto (key, gold, ttl) VALUES ('conf_zero', 1, 0) \
             ON CONFLICT (key) DO UPDATE SET gold = 5",
        )
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO ttl_auto (key, gold, ttl) VALUES ('conf_set', 1, 1200) \
             ON CONFLICT (key) DO UPDATE SET gold = 5",
        )
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO ttl_auto (key, gold) VALUES ('conf_m1', 1), ('conf_m2', 1) \
             ON CONFLICT (key) DO UPDATE SET gold = 6",
        )
        .await
        .unwrap();
    server
        .exec("UPSERT INTO ttl_auto (key, gold) VALUES ('ups1', 2)")
        .await
        .unwrap();
    server
        .exec("UPSERT INTO ttl_auto (key, gold, ttl) VALUES ('ups_null', 2, NULL)")
        .await
        .unwrap();
    server
        .exec("UPSERT INTO ttl_auto (key, gold, ttl) VALUES ('ups_zero', 2, 0)")
        .await
        .unwrap();
    server
        .exec("UPSERT INTO ttl_auto (key, gold, ttl) VALUES ('ups_set', 2, 1200)")
        .await
        .unwrap();
    server
        .exec(
            "UPSERT INTO ttl_auto (key, gold, ttl) VALUES \
             ('ups_m_keep', 2, NULL), \
             ('ups_m_zero', 2, 0), \
             ('ups_m_set', 2, 1200)",
        )
        .await
        .unwrap();
    server
        .exec("SELECT TRANSFER('ttl_auto', 'xfer_src', 'xfer_dst', 'gold', 5)")
        .await
        .unwrap();
    server
        .exec("SELECT TRANSFER_ITEM('ttl_auto', 'ttl_auto', 'sw', 'a1', 'b1')")
        .await
        .unwrap();
    server
        .exec("SELECT TRANSFER_ITEM('ttl_auto', 'ttl_auto', 'sw', 'c1', 'd1')")
        .await
        .unwrap();

    let mut resp = server.resp_session("ttl_auto_user", "ttl_auto").await;
    assert_eq!(
        resp.cmd(&["HSET", "hset_k", "gold", "9"]).await,
        Reply::Integer(0)
    );
    assert_eq!(
        resp.cmd(&["SET", "rset_k", "99"]).await,
        Reply::Simple("OK".into())
    );

    for k in [
        "upd_pk",
        "upd_in1",
        "upd_in2",
        "upd_scan",
        "conf1",
        "conf_null",
        "conf_m1",
        "conf_m2",
        "ups1",
        "ups_null",
        "ups_m_keep",
        "xfer_src",
        "xfer_dst",
        "b1:sw",
        "d1:sw",
        "hset_k",
    ] {
        let t = ttl_secs(&mut resp, k).await;
        assert!(
            (1..=600).contains(&t),
            "autocommit key '{k}' must keep TTL in 1..=600, got {t}"
        );
    }
    for k in ["conf_set", "ups_set", "ups_m_set"] {
        let t = ttl_secs(&mut resp, k).await;
        assert!(
            (601..=1200).contains(&t),
            "autocommit key '{k}' with explicit ttl 1200 must be in 601..=1200, got {t}"
        );
    }
    for k in ["conf_zero", "ups_zero", "ups_m_zero", "rset_k"] {
        assert_eq!(
            ttl_secs(&mut resp, k).await,
            -1,
            "autocommit key '{k}' must be persistent (-1)"
        );
    }
    assert_eq!(ttl_secs(&mut resp, "a1:sw").await, -2);
    assert_eq!(ttl_secs(&mut resp, "c1:sw").await, -2);
}

/// Real `BEGIN ... COMMIT` blocks match autocommit for every write surface,
/// including `DELETE` + `INSERT` not reviving a deleted row's TTL and a
/// same-block `INSERT` with TTL + `UPDATE` keeping the staged TTL.
///
/// Mutation that turns this test red: calling `stage_kv_ttl_side_effect(ctx, 0)`
/// or `clear_kv_staged_ttl` in `stage_kv_{conflict,batch,transfer,predicate}.rs`
/// drops the TTL to `-1` after `COMMIT`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_writes_preserve_ttl_in_transaction_block() {
    let server = TestServer::start().await;
    create_kv(&server, "ttl_blk").await;

    server
        .exec(
            "INSERT INTO ttl_blk (key, gold, ttl) VALUES \
             ('upd_pk', 100, 600), \
             ('upd_in1', 100, 600), \
             ('upd_in2', 100, 600), \
             ('upd_scan', 100, 600), \
             ('conf1', 100, 600), \
             ('conf_zero', 100, 600), \
             ('conf_set', 100, 600), \
             ('conf_m1', 100, 600), \
             ('conf_m2', 100, 600), \
             ('ups1', 100, 600), \
             ('ups_zero', 100, 600), \
             ('ups_set', 100, 600), \
             ('ups_m1', 100, 600), \
             ('ups_m2', 100, 600), \
             ('xfer_src', 100, 600), \
             ('xfer_dst', 100, 600), \
             ('a2:sw', 100, 600), \
             ('c2:sw', 100, 600), \
             ('d2:sw', 100, 600), \
             ('del_ins', 100, 600)",
        )
        .await
        .unwrap();

    server.exec("BEGIN").await.unwrap();
    server
        .exec("UPDATE ttl_blk SET gold = 2 WHERE key = 'upd_pk'")
        .await
        .unwrap();
    server
        .exec("UPDATE ttl_blk SET gold = 3 WHERE key IN ('upd_in1', 'upd_in2')")
        .await
        .unwrap();
    server
        .exec("UPDATE ttl_blk SET gold = 4 WHERE gold = 100 AND key = 'upd_scan'")
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO ttl_blk (key, gold) VALUES ('conf1', 1) \
             ON CONFLICT (key) DO UPDATE SET gold = 5",
        )
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO ttl_blk (key, gold, ttl) VALUES ('conf_zero', 1, 0) \
             ON CONFLICT (key) DO UPDATE SET gold = 5",
        )
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO ttl_blk (key, gold, ttl) VALUES ('conf_set', 1, 1200) \
             ON CONFLICT (key) DO UPDATE SET gold = 5",
        )
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO ttl_blk (key, gold) VALUES ('conf_m1', 1), ('conf_m2', 1) \
             ON CONFLICT (key) DO UPDATE SET gold = 6",
        )
        .await
        .unwrap();
    server
        .exec("UPSERT INTO ttl_blk (key, gold) VALUES ('ups1', 2)")
        .await
        .unwrap();
    server
        .exec("UPSERT INTO ttl_blk (key, gold, ttl) VALUES ('ups_zero', 2, 0)")
        .await
        .unwrap();
    server
        .exec("UPSERT INTO ttl_blk (key, gold, ttl) VALUES ('ups_set', 2, 1200)")
        .await
        .unwrap();
    server
        .exec("UPSERT INTO ttl_blk (key, gold) VALUES ('ups_m1', 2), ('ups_m2', 3)")
        .await
        .unwrap();
    server
        .exec("SELECT TRANSFER('ttl_blk', 'xfer_src', 'xfer_dst', 'gold', 5)")
        .await
        .unwrap();
    server
        .exec("SELECT TRANSFER_ITEM('ttl_blk', 'ttl_blk', 'sw', 'a2', 'b2')")
        .await
        .unwrap();
    server
        .exec("SELECT TRANSFER_ITEM('ttl_blk', 'ttl_blk', 'sw', 'c2', 'd2')")
        .await
        .unwrap();
    server
        .exec("DELETE FROM ttl_blk WHERE key = 'del_ins'")
        .await
        .unwrap();
    server
        .exec("INSERT INTO ttl_blk (key, gold) VALUES ('del_ins', 1)")
        .await
        .unwrap();
    server
        .exec("INSERT INTO ttl_blk (key, gold, ttl) VALUES ('staged_upd', 1, 900)")
        .await
        .unwrap();
    server
        .exec("UPDATE ttl_blk SET gold = 3 WHERE key = 'staged_upd'")
        .await
        .unwrap();
    server.exec("COMMIT").await.unwrap();

    let mut resp = server.resp_session("ttl_blk_user", "ttl_blk").await;
    for k in [
        "upd_pk", "upd_in1", "upd_in2", "upd_scan", "conf1", "conf_m1", "conf_m2", "ups1",
        "ups_m1", "ups_m2", "xfer_src", "xfer_dst", "b2:sw", "d2:sw",
    ] {
        let t = ttl_secs(&mut resp, k).await;
        assert!(
            (1..=600).contains(&t),
            "committed block key '{k}' must keep TTL in 1..=600, got {t}"
        );
    }
    let staged_t = ttl_secs(&mut resp, "staged_upd").await;
    assert!(
        (601..=900).contains(&staged_t),
        "same-block INSERT(900) + UPDATE must keep staged TTL in 601..=900, got {staged_t}"
    );
    for k in ["conf_set", "ups_set"] {
        let t = ttl_secs(&mut resp, k).await;
        assert!(
            (601..=1200).contains(&t),
            "committed block key '{k}' with explicit ttl 1200 must be in 601..=1200, got {t}"
        );
    }
    for k in ["conf_zero", "ups_zero", "del_ins"] {
        assert_eq!(
            ttl_secs(&mut resp, k).await,
            -1,
            "committed block key '{k}' must be persistent (-1)"
        );
    }
}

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
