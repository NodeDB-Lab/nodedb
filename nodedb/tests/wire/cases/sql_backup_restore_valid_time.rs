// SPDX-License-Identifier: BUSL-1.1

//! RESTORE of a bitemporal columnar and a bitemporal timeseries collection
//! keeps every row's stamps.
//!
//! A RESTORE re-ingests each stored version with the `_ts_system` and the
//! valid interval it holds. Every other ingest refuses a client
//! `_ts_system`. A RESTORE is the one write that carries stored stamps.
//!
//! - `AS OF VALID TIME` reads each row inside its interval only.
//! - `AS OF SYSTEM TIME` before the DELETE reads the deleted row.
//! - A current read does not see the deleted row.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use futures::SinkExt;

use crate::harness::TestServer;

const TENANT: u64 = 1;
const COLUMNAR: &str = "rvt_columnar";
const TIMESERIES: &str = "rvt_metrics";

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

/// Restore `envelope` into `TENANT` with `FORCE`.
async fn push_restore_force(client: &tokio_postgres::Client, envelope: Vec<u8>) {
    let sink = client
        .copy_in::<_, Bytes>(&format!("COPY tenant_restore({TENANT}) FROM STDIN FORCE"))
        .await
        .expect("copy_in: RESTORE TENANT FORCE");
    let mut sink = std::pin::pin!(sink);
    sink.as_mut()
        .send(Bytes::from(envelope))
        .await
        .expect("send backup bytes");
    sink.as_mut().finish().await.expect("finish RESTORE");
}

/// Every first-column value `sql` returns, sorted.
async fn sorted(server: &TestServer, sql: &str) -> Vec<String> {
    let mut rows = server
        .query_text(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    rows.sort();
    rows
}

/// Every read the test compares before the backup and after the RESTORE,
/// with the rows it returns.
async fn snapshot(server: &TestServer, before_delete: i64) -> Vec<(String, Vec<String>)> {
    let reads = [
        format!("SELECT id FROM {COLUMNAR}"),
        format!("SELECT id FROM {COLUMNAR} AS OF VALID TIME 1500"),
        format!("SELECT id FROM {COLUMNAR} AS OF VALID TIME 2500"),
        format!("SELECT id FROM {COLUMNAR} AS OF SYSTEM TIME {before_delete}"),
        format!("SELECT host FROM {TIMESERIES} AS OF VALID TIME 1500"),
        format!("SELECT host FROM {TIMESERIES} AS OF VALID TIME 2500"),
    ];
    let mut out = Vec::with_capacity(reads.len());
    for sql in reads {
        let rows = sorted(server, &sql).await;
        out.push((sql, rows));
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_keeps_every_rows_valid_interval_and_system_time() {
    let server = TestServer::start().await;
    for sql in [
        format!(
            "CREATE COLLECTION {COLUMNAR} (id BIGINT PRIMARY KEY, v BIGINT) \
             WITH (engine='columnar', bitemporal=true)"
        ),
        format!(
            "CREATE COLLECTION {TIMESERIES} (ts BIGINT TIME_KEY, host TEXT, value FLOAT) \
             WITH (engine='timeseries', bitemporal=true)"
        ),
        format!(
            "INSERT INTO {COLUMNAR} (id, v, _ts_valid_from, _ts_valid_until) \
             VALUES (1, 10, 1000, 2000)"
        ),
        format!("INSERT INTO {COLUMNAR} (id, v, _ts_valid_from) VALUES (2, 20, 1000)"),
        format!(
            "INSERT INTO {TIMESERIES} (ts, host, value, _ts_valid_from, _ts_valid_until) \
             VALUES (1000, 'a', 1.5, 1000, 2000)"
        ),
        format!(
            "INSERT INTO {TIMESERIES} (ts, host, value, _ts_valid_from) \
             VALUES (2000, 'b', 2.5, 1000)"
        ),
    ] {
        server
            .exec(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    // Margins on both sides of `before_delete` keep millisecond rounding out.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let before_delete = now_ms();
    tokio::time::sleep(Duration::from_millis(50)).await;
    server
        .exec(&format!("DELETE FROM {COLUMNAR} WHERE id = 2"))
        .await
        .expect("DELETE");

    let expected = snapshot(&server, before_delete).await;
    let rows_of = |at: usize| expected[at].1.clone();
    assert_eq!(rows_of(0), ["1"], "the deleted row is gone");
    assert!(
        rows_of(2).is_empty(),
        "row 1 ends at 2000, row 2 is deleted"
    );
    assert_eq!(rows_of(3), ["1", "2"], "history before the DELETE");
    assert_eq!(rows_of(4), ["a", "b"], "both points are valid at 1500");
    assert_eq!(rows_of(5), ["b"], "point a ends at 2000");

    let envelope = super::backup_support::drain_backup(&server.client, TENANT)
        .await
        .expect("BACKUP TENANT");
    for collection in [COLUMNAR, TIMESERIES] {
        server
            .exec(&format!("DROP COLLECTION {collection} PURGE"))
            .await
            .unwrap_or_else(|e| panic!("DROP COLLECTION {collection} PURGE: {e}"));
    }
    push_restore_force(&server.client, envelope).await;

    assert_eq!(
        snapshot(&server, before_delete).await,
        expected,
        "every read answers as before the backup"
    );
}
