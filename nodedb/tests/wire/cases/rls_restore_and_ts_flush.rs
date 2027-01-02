// SPDX-License-Identifier: BUSL-1.1

//! Wire regression tests for:
//! - `#792`: `RESTORE DATABASE` must not fail with a `surrogate_identity`
//!   conflict (`'daily'` vs `'00000001'`) after an RLS-governed `UPDATE` or
//!   `DELETE` on a `document_strict` collection.
//! - `#795`: First multi-interval idle flush of a new timeseries collection
//!   must not race `ensure_ts_registry`'s crash recovery and delete its own
//!   in-flight `pending-*` staging directories.

use std::time::Duration;

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn issue_792_rls_update_backup_restore_keeps_surrogate_identity() {
    let server = TestServer::start().await;
    let db = "rls_restore_792";
    for sql in [
        format!("CREATE DATABASE {db}"),
        format!("USE DATABASE {db}"),
        "CREATE COLLECTION c1 (id TEXT PRIMARY KEY, owner TEXT NOT NULL, n INT NOT NULL) \
         WITH (engine='document_strict')"
            .to_string(),
        "CREATE RLS POLICY p_all ON c1 FOR WRITE USING (owner = 'alice')".to_string(),
        "INSERT INTO c1 (id, owner, n) VALUES ('daily', 'alice', 1)".to_string(),
        "UPDATE c1 SET n = 2 WHERE id = 'daily'".to_string(),
    ] {
        server
            .exec(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    let uri = server.backup_uri("rls_restore_792.ndbb");
    server
        .exec(&format!("BACKUP DATABASE {db} TO '{uri}'"))
        .await
        .expect("backup succeeds");
    server
        .exec(&format!("RESTORE DATABASE {db} FROM '{uri}' FORCE"))
        .await
        .expect("restore succeeds without surrogate_identity conflict");

    let rows = server
        .query_rows("SELECT id, n FROM c1 WHERE id = 'daily'")
        .await
        .expect("query restored row");
    assert_eq!(rows, vec![vec!["daily", "2"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn issue_795_timeseries_first_multi_interval_flush_and_concurrent_reads() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION ts_795 (ts BIGINT TIME_KEY, v DOUBLE) \
             WITH (engine='timeseries', partition_by='1h')",
        )
        .await
        .expect("create ts_795");

    let base_ms: i64 = 1_700_000_000_000;
    for i in 0..10i64 {
        let ts = base_ms + i * 3_600_000;
        let sql = format!("INSERT INTO ts_795 (ts, v) VALUES ({ts}, {i}.5)");
        server.exec(&sql).await.expect("insert ts row");
    }

    // Issue concurrent reads across the 5s idle-flush window so
    // `ensure_ts_registry` exercises the in-flight offload guard (#795).
    for _ in 0..14 {
        let rows = server
            .query_rows("SELECT count(*) FROM ts_795")
            .await
            .expect("query ts_795");
        assert_eq!(rows, vec![vec!["10"]]);
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}
