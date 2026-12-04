// SPDX-License-Identifier: BUSL-1.1

//! End-to-end regression tests for NodeDB-Lab/nodedb#457:
//! - Live `document_strict` inserts never charge reclaimable MVCC memory history and never stall.
//! - Overwrites generating history push `DocumentStrict` past 95% (`Emergency`), causing new growing
//!   writes to fast-fail with SQLSTATE `53200` (backpressure) without writing to disk.
//! - Under `Emergency`, `SELECT`, `DELETE`, `TRUNCATE`, `PurgeVersionsBelow`, and `DROP ... PURGE`
//!   all drain and succeed.
//! - Restarting the node while stored reclaimable history >= 95% boots cleanly without `StartupError`.

use std::time::{Duration, Instant};

use crate::harness::TestServer;

const MEMORY_LIMIT: usize = 128 * 1024 * 1024;
const STRICT_FRACTION: f64 = 0.00025; // ~33,554 bytes budget (~31,877 Emergency threshold)
const PURGE_WAIT: Duration = Duration::from_secs(45);

/// `(used_bytes, limit_bytes)` for `DocumentStrict` from `SHOW MEMORY`.
async fn strict_memory(server: &TestServer) -> (u64, u64) {
    let rows = server.query_rows("SHOW MEMORY").await.expect("SHOW MEMORY");
    let row = rows
        .iter()
        .find(|r| r.first().map(String::as_str) == Some("DocumentStrict"))
        .unwrap_or_else(|| panic!("SHOW MEMORY missing DocumentStrict row: {rows:?}"));
    let used = row
        .get(1)
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or_else(|| panic!("invalid used bytes in row: {row:?}"));
    let limit = row
        .get(2)
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or_else(|| panic!("invalid limit bytes in row: {row:?}"));
    (used, limit)
}

fn pad(tag: usize, len: usize) -> String {
    let prefix = format!("{tag:04}-");
    let mut out = String::with_capacity(len);
    while out.len() < len {
        out.push_str(&prefix);
    }
    out.truncate(len);
    out
}

fn assert_backpressure_53200(err: tokio_postgres::Error, context: &str) {
    let db_err = err
        .as_db_error()
        .unwrap_or_else(|| panic!("{context}: expected DbError, got {err}"));
    assert_eq!(
        db_err.code().code(),
        "53200",
        "{context}: expected SQLSTATE 53200 (OUT_OF_MEMORY), got {}: {}",
        db_err.code().code(),
        db_err.message()
    );
    let msg = db_err.message().to_lowercase();
    assert!(
        msg.contains("document_strict")
            && (msg.contains("backpressure") || msg.contains("memory budget exhausted")),
        "{context}: expected engine backpressure message, got: {}",
        db_err.message()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn strict_live_inserts_do_not_stall_emergency_fast_fails_and_restarts_cleanly() {
    let server =
        TestServer::start_with_document_strict_budget(MEMORY_LIMIT, STRICT_FRACTION, false).await;
    server
        .exec(
            "CREATE COLLECTION strict_457 (id TEXT PRIMARY KEY, payload TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("CREATE COLLECTION");

    let (_, limit) = strict_memory(&server).await;
    assert!(
        limit > 0 && limit < 64 * 1024,
        "unexpected test DocumentStrict limit: {limit}"
    );

    // 1. Insert more live bytes than the entire DocumentStrict budget (24 * 2 KiB = ~48 KiB > ~33.5 KiB).
    // Live on-disk rows must NOT charge reclaimable MVCC history, so utilization stays 0.
    for i in 0..24 {
        server
            .exec(&format!(
                "INSERT INTO strict_457 (id, payload) VALUES ('k{i}', '{}')",
                pad(i, 2048)
            ))
            .await
            .unwrap_or_else(|e| panic!("live insert k{i} must not stall: {e}"));
    }
    let (used_live, _) = strict_memory(&server).await;
    assert_eq!(
        used_live, 0,
        "live inserts must not charge reclaimable history"
    );

    // 2. Drive DocumentStrict >= 95% (Emergency) via superseded versions.
    let mut round = 1;
    let mut hit_backpressure = false;
    while round <= 20 {
        let sql = format!(
            "UPDATE strict_457 SET payload = '{}' WHERE id = 'k0'",
            pad(round, 2048)
        );
        match server.client.simple_query(&sql).await {
            Ok(_) => round += 1,
            Err(e) => {
                assert_backpressure_53200(e, "update pushing into Emergency");
                hit_backpressure = true;
                break;
            }
        }
    }
    let (used_emg, limit) = strict_memory(&server).await;
    assert!(
        hit_backpressure || (used_emg * 100) / limit >= 95,
        "expected Emergency (>=95% of {limit}): used={used_emg}, hit_backpressure={hit_backpressure}"
    );

    // 3. New growing INSERT rejects immediately with 53200 and writes nothing to disk.
    let start = Instant::now();
    let err = server
        .client
        .simple_query(&format!(
            "INSERT INTO strict_457 (id, payload) VALUES ('rejected', '{}')",
            pad(99, 512)
        ))
        .await
        .expect_err("INSERT at Emergency must reject immediately");
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "INSERT refusal stalled instead of fast-failing: {:?}",
        start.elapsed()
    );
    assert_backpressure_53200(err, "INSERT under Emergency");

    // 4. SELECT and DELETE succeed under Emergency.
    let count = server
        .query_text("SELECT COUNT(*) FROM strict_457")
        .await
        .expect("SELECT under Emergency must succeed");
    assert_eq!(count, vec!["24"], "rejected INSERT must not touch storage");

    server
        .exec("DELETE FROM strict_457 WHERE id = 'k1'")
        .await
        .expect("DELETE under Emergency must succeed");

    // 5. Restart while DocumentStrict reclaimable history is still >= 95% (Emergency).
    // Must boot cleanly without StartupError or SPSC intake deadlock.
    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;

    let (server, _dir) = TestServer::open_on_path_with_document_strict_budget(
        dir,
        MEMORY_LIMIT,
        STRICT_FRACTION,
        false,
    )
    .await;

    let (after_boot_used, after_boot_limit) = strict_memory(&server).await;
    assert!(
        (after_boot_used * 100) / after_boot_limit >= 95,
        "rebooted server should still reflect >=95% Emergency history: {after_boot_used}/{after_boot_limit}"
    );
    let count_after_boot = server
        .query_text("SELECT COUNT(*) FROM strict_457")
        .await
        .expect("SELECT after boot under Emergency must succeed");
    assert_eq!(count_after_boot, vec!["23"]);

    let err_after_boot = server
        .client
        .simple_query("INSERT INTO strict_457 (id, payload) VALUES ('post_boot_reject', 'x')")
        .await
        .expect_err("INSERT after boot under Emergency must reject immediately");
    assert_backpressure_53200(err_after_boot, "post-boot INSERT under Emergency");

    // 6. TRUNCATE and DROP COLLECTION ... PURGE succeed under Emergency and release history.
    server
        .exec("TRUNCATE strict_457")
        .await
        .expect("TRUNCATE under Emergency must succeed");
    server
        .exec("DROP COLLECTION strict_457 PURGE")
        .await
        .expect("DROP COLLECTION PURGE under Emergency must succeed");

    let (after_purge_used, _) = strict_memory(&server).await;
    assert_eq!(
        after_purge_used, 0,
        "DROP ... PURGE must release all DocumentStrict history bytes"
    );

    server
        .exec(
            "CREATE COLLECTION strict_457 (id TEXT PRIMARY KEY, payload TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("re-create strict_457");
    server
        .exec("INSERT INTO strict_457 (id, payload) VALUES ('fresh', 'ok')")
        .await
        .expect("INSERT after DROP PURGE recovery must succeed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn version_cleanup_reclaims_strict_emergency_history_for_fresh_writes() {
    let server =
        TestServer::start_with_document_strict_budget(MEMORY_LIMIT, STRICT_FRACTION, true).await;
    server
        .exec(
            "CREATE COLLECTION vc_strict_457 (id TEXT PRIMARY KEY, payload TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("CREATE COLLECTION");
    server
        .exec(&format!(
            "INSERT INTO vc_strict_457 (id, payload) VALUES ('k0', '{}')",
            pad(0, 2048)
        ))
        .await
        .expect("seed insert");

    for round in 1..=25 {
        let sql = format!(
            "UPDATE vc_strict_457 SET payload = '{}' WHERE id = 'k0'",
            pad(round, 2048)
        );
        if let Err(e) = server.client.simple_query(&sql).await {
            assert_backpressure_53200(e, "pushing vc_strict_457 into Emergency");
            break;
        }
    }

    let err = server
        .client
        .simple_query("INSERT INTO vc_strict_457 (id, payload) VALUES ('blocked', 'x')")
        .await
        .expect_err("INSERT must reject while in Emergency");
    assert_backpressure_53200(err, "INSERT blocked prior to purge");

    let started = Instant::now();
    let (_, limit) = strict_memory(&server).await;
    while started.elapsed() < PURGE_WAIT {
        let (used, _) = strict_memory(&server).await;
        if (used * 100) / limit < 50 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    let (after_used, _) = strict_memory(&server).await;
    assert!(
        (after_used * 100) / limit < 50,
        "PurgeVersionsBelow did not release DocumentStrict history in time: {after_used}/{limit}"
    );

    server
        .exec("INSERT INTO vc_strict_457 (id, payload) VALUES ('recovered', 'ok')")
        .await
        .expect("INSERT after PurgeVersionsBelow recovery must succeed");
}
