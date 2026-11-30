// SPDX-License-Identifier: BUSL-1.1

//! WAL out-of-space / durability failure flips the node into read-only mode
//! until restart.
//!
//! Once tripped:
//! - new writes (INSERT / UPDATE / DELETE / explicit-txn COMMIT) fail fast at
//!   admission with SQLSTATE `53100` (`Error::WalReadOnly`) without appending to
//!   the WAL buffer or minting LSNs;
//! - previously committed `SELECT` reads (scans and point gets) continue to
//!   succeed;
//! - `GET /healthz` returns `503 Service Unavailable` with degraded status and
//!   reason `"wal_out_of_space"`;
//! - `GET /metrics` exposes `nodedb_wal_read_only 1`.

use nodedb_test_support::pgwire_harness::TestServer;
use nodedb_types::error::sqlstate;

async fn assert_write_refused(server: &TestServer, sql: &str) {
    let error = server
        .client
        .simple_query(sql)
        .await
        .expect_err("write must fail once WAL is read-only");
    let db_error = error.as_db_error().expect("pgwire server DbError");
    assert_eq!(db_error.code().code(), sqlstate::DISK_FULL, "{db_error}");
    assert!(
        db_error.message().contains("WAL is read-only"),
        "expected read-only WAL message, got: {}",
        db_error.message()
    );
}

async fn get_healthz(http_port: u16) -> (reqwest::StatusCode, serde_json::Value) {
    let url = format!("http://127.0.0.1:{http_port}/healthz");
    let resp = reqwest::Client::new()
        .get(&url)
        .send()
        .await
        .expect("GET /healthz");
    let status = resp.status();
    let body: serde_json::Value = resp.json().await.expect("parse /healthz JSON");
    (status, body)
}

async fn get_metrics(http_port: u16) -> String {
    let url = format!("http://127.0.0.1:{http_port}/metrics");
    let resp = reqwest::Client::new()
        .get(&url)
        .send()
        .await
        .expect("GET /metrics");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    resp.text().await.expect("read /metrics body")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wal_read_only_refuses_writes_preserves_reads_and_degrades_healthz() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION wal_ro_docs")
        .await
        .expect("CREATE COLLECTION");
    server
        .exec("INSERT INTO wal_ro_docs (id, payload) VALUES ('seed-1', 'alpha')")
        .await
        .expect("seed row 1");
    server
        .exec("INSERT INTO wal_ro_docs (id, payload) VALUES ('seed-2', 'beta')")
        .await
        .expect("seed row 2");

    assert!(!server.shared.wal.is_read_only());
    let (before_status, before_health) = get_healthz(server.http_port).await;
    assert_eq!(
        before_status,
        reqwest::StatusCode::OK,
        "healthy node must return 200 before trip: {before_health}"
    );
    assert_eq!(before_health["wal_read_only"], false);
    assert!(
        get_metrics(server.http_port)
            .await
            .contains("nodedb_wal_read_only 0\n"),
        "expected nodedb_wal_read_only 0 before trip"
    );

    server
        .shared
        .wal
        .trip_read_only_for_testing("WAL write failed: no space left on device (test)");
    assert!(server.shared.wal.is_read_only());

    let lsn_at_trip = server.shared.wal.next_lsn();

    assert_write_refused(
        &server,
        "INSERT INTO wal_ro_docs (id, payload) VALUES ('blocked', 'gamma')",
    )
    .await;
    assert_write_refused(
        &server,
        "UPDATE wal_ro_docs SET payload = 'mutated' WHERE id = 'seed-1'",
    )
    .await;
    assert_write_refused(&server, "DELETE FROM wal_ro_docs WHERE id = 'seed-2'").await;

    server.exec("BEGIN").await.expect("BEGIN");
    assert_write_refused(
        &server,
        "INSERT INTO wal_ro_docs (id, payload) VALUES ('txn-row', 'staged')",
    )
    .await;
    server.exec("ROLLBACK").await.ok();

    assert_eq!(
        server.shared.wal.next_lsn(),
        lsn_at_trip,
        "rejected writes must not append or mint WAL LSNs"
    );

    let all_ids = server
        .query_text("SELECT id FROM wal_ro_docs ORDER BY id")
        .await
        .expect("SELECT scan must keep succeeding while WAL is read-only");
    assert_eq!(all_ids, vec!["seed-1", "seed-2"]);

    let point_payload = server
        .query_text("SELECT payload FROM wal_ro_docs WHERE id = 'seed-1'")
        .await
        .expect("PointGet SELECT must keep succeeding while WAL is read-only");
    assert_eq!(point_payload, vec!["alpha"]);

    let (status, health) = get_healthz(server.http_port).await;
    assert_eq!(status, reqwest::StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(health["status"], "degraded");
    assert_eq!(health["reason"], "wal_out_of_space");
    assert_eq!(health["wal_read_only"], true);
    assert_eq!(
        health["detail"],
        "WAL write failed: no space left on device (test)"
    );

    assert!(
        get_metrics(server.http_port)
            .await
            .contains("nodedb_wal_read_only 1\n"),
        "expected nodedb_wal_read_only 1 after trip"
    );
}

#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failpoint_out_of_space_flips_wal_read_only_end_to_end() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION wal_enospc")
        .await
        .expect("CREATE COLLECTION");
    server
        .exec("INSERT INTO wal_enospc (id, payload) VALUES ('committed', 'keep-me')")
        .await
        .expect("seed committed row");

    {
        let _guard = nodedb::fail_point::FailGuard::fail("wal::flush_out_of_space", "disk full");
        server
            .client
            .simple_query("INSERT INTO wal_enospc (id, payload) VALUES ('trip', 'boom')")
            .await
            .expect_err("write must fail when WAL flush hits OutOfSpace");
    }

    assert!(
        server.shared.wal.is_read_only(),
        "WAL must remain read-only until restart after OutOfSpace"
    );
    let lsn_after_trip = server.shared.wal.next_lsn();

    assert_write_refused(
        &server,
        "INSERT INTO wal_enospc (id, payload) VALUES ('after', 'nope')",
    )
    .await;
    assert_eq!(
        server.shared.wal.next_lsn(),
        lsn_after_trip,
        "post-trip write must be rejected at admission without minting an LSN"
    );

    let committed = server
        .query_text("SELECT payload FROM wal_enospc WHERE id = 'committed'")
        .await
        .expect("committed row must stay readable via SELECT");
    assert_eq!(committed, vec!["keep-me"]);

    let (status, health) = get_healthz(server.http_port).await;
    assert_eq!(status, reqwest::StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(health["status"], "degraded");
    assert_eq!(health["reason"], "wal_out_of_space");
    assert_eq!(health["wal_read_only"], true);

    assert!(
        get_metrics(server.http_port)
            .await
            .contains("nodedb_wal_read_only 1\n"),
        "expected nodedb_wal_read_only 1 after OutOfSpace flip"
    );
}
