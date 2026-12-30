// SPDX-License-Identifier: BUSL-1.1

//! Wire regression tests for Track 1:
//! - `#773`: Concurrent native `OpCode::PointPut` requests coalesced by
//!   `poll_write_batch` all return `Status::Ok` with `rows_affected == Some(1)`
//!   (never `NDB-9000` "INSERT response is missing its affected count").
//! - `#775`: Sequential `INSERT`s inside a single transaction into a
//!   collection with a `UNIQUE` index enforce duplicates and savepoint
//!   rollback cleanly via the incremental `StagedUniqueCache`.

use std::collections::HashMap;

use nodedb_test_support::native_harness::{open_trust_session, send_request};
use nodedb_types::Value;
use nodedb_types::protocol::{OpCode, ResponseStatus, TextFields};

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_native_point_puts_report_affected_one() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION sw_773 (id TEXT PRIMARY KEY, n BIGINT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create sw_773");

    let mut tasks = tokio::task::JoinSet::new();
    for client in 0..4u32 {
        let port = server.native_port;
        tasks.spawn(async move {
            let mut stream = open_trust_session(port, "nodedb").await;
            let mut errors = Vec::new();
            for row in 0..25u32 {
                let mut doc = HashMap::new();
                doc.insert("n".to_string(), Value::Integer(i64::from(row)));
                let body = zerompk::to_msgpack_vec(&Value::Object(doc)).expect("encode body");
                let resp = send_request(
                    &mut stream,
                    u64::from(row + 2),
                    OpCode::PointPut,
                    TextFields {
                        collection: Some("sw_773".to_string()),
                        document_id: Some(format!("c{client}r{row}")),
                        data: Some(body),
                        ..Default::default()
                    },
                )
                .await;
                if resp.status != ResponseStatus::Ok || resp.rows_affected != Some(1) {
                    errors.push(format!("c{client}r{row}: {resp:?}"));
                }
            }
            errors
        });
    }

    let mut errors = Vec::new();
    while let Some(res) = tasks.join_next().await {
        errors.extend(res.expect("join"));
    }
    assert!(errors.is_empty(), "PointPut errors: {errors:?}");

    let rows = server
        .query_rows("SELECT COUNT(*) FROM sw_773")
        .await
        .expect("count sw_773");
    assert_eq!(rows, vec![vec!["100"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn txn_unique_inserts_enforce_duplicates_and_savepoint_rollback() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION sw_775 (id TEXT PRIMARY KEY, k TEXT NOT NULL) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create sw_775");
    server
        .exec("CREATE UNIQUE INDEX u_sw_775 ON sw_775 (k)")
        .await
        .expect("create unique index");

    server.exec("BEGIN").await.expect("begin");
    for i in 0..150u32 {
        server
            .exec(&format!(
                "INSERT INTO sw_775 (id, k) VALUES ('r{i}', 'k{i}')"
            ))
            .await
            .expect("insert unique row");
    }

    // Duplicate key inside same txn must fail cleanly (guarded by savepoint so txn stays usable).
    server
        .exec("SAVEPOINT sp_dup")
        .await
        .expect("savepoint dup");
    let dup = server
        .exec("INSERT INTO sw_775 (id, k) VALUES ('dup', 'k10')")
        .await;
    assert!(dup.is_err(), "duplicate staged unique key must fail");
    server
        .exec("ROLLBACK TO SAVEPOINT sp_dup")
        .await
        .expect("rollback sp_dup");

    // Savepoint rollback releases a staged key for reuse.
    server.exec("SAVEPOINT sp1").await.expect("savepoint");
    server
        .exec("INSERT INTO sw_775 (id, k) VALUES ('tmp', 'k_tmp')")
        .await
        .expect("insert tmp");
    server
        .exec("ROLLBACK TO SAVEPOINT sp1")
        .await
        .expect("rollback to savepoint");
    server
        .exec("INSERT INTO sw_775 (id, k) VALUES ('reused', 'k_tmp')")
        .await
        .expect("reuse rolled-back key");

    server.exec("COMMIT").await.expect("commit");
    let rows = server
        .query_rows("SELECT COUNT(*) FROM sw_775")
        .await
        .expect("count sw_775");
    assert_eq!(rows, vec![vec!["151"]]);
}
