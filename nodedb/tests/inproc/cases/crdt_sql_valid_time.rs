// SPDX-License-Identifier: BUSL-1.1

//! Valid time a SQL write names on a bitemporal CRDT collection.
//!
//! A CRDT row body never holds `_ts_valid_from` or `_ts_valid_until`. The
//! SQL planner lifts them out of the row, and the CRDT row write carries the
//! interval beside the fields. The row version it stores takes the interval.
//! `AS OF VALID TIME t` then reads the version whose interval holds `t`.

use std::collections::HashMap;
use std::time::Duration;

use nodedb_test_support::pgwire_harness::TestServer;

use super::bitemporal_crdt_sync::{BITEMPORAL, crdt_server};

/// One stored version: `(email, valid from, valid until)`.
type Version = (String, i64, i64);

fn version(email: &str, from_ms: i64, until_ms: i64) -> Version {
    (email.to_string(), from_ms, until_ms)
}

/// The ids `AS OF VALID TIME at` reads from the bitemporal collection.
async fn ids_valid_at(server: &TestServer, at: i64) -> Vec<String> {
    let mut ids = server
        .query_text(&format!(
            "SELECT id FROM {BITEMPORAL} AS OF VALID TIME {at}"
        ))
        .await
        .unwrap_or_else(|e| panic!("valid-time read at {at}: {e}"));
    ids.sort();
    ids
}

/// Every version of `id`, oldest first.
async fn versions(server: &TestServer, id: &str) -> Vec<Version> {
    let mut rows = server
        .query_named_rows(&format!(
            "SELECT * FROM {BITEMPORAL} AS OF SYSTEM TIME NULL WHERE id = '{id}'"
        ))
        .await
        .unwrap_or_else(|e| panic!("audit read of {id}: {e}"));
    let int = |row: &HashMap<String, String>, column: &str| -> i64 {
        row.get(column)
            .and_then(|text| text.parse().ok())
            .unwrap_or_else(|| panic!("{column} is not an integer in {row:?}"))
    };
    rows.sort_by_key(|row| int(row, "_ts_system"));
    rows.iter()
        .map(|row| {
            (
                row.get("email").cloned().unwrap_or_default(),
                int(row, "_ts_valid_from"),
                int(row, "_ts_valid_until"),
            )
        })
        .collect()
}

/// Run `statement`, then wait so the next version takes a later system
/// stamp than this one.
async fn exec(server: &TestServer, statement: &str) {
    server
        .exec(statement)
        .await
        .unwrap_or_else(|e| panic!("{statement}: {e}"));
    tokio::time::sleep(Duration::from_millis(20)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_inserted_interval_bounds_the_valid_time_read() {
    let server = crdt_server().await;
    exec(
        &server,
        &format!(
            "INSERT INTO {BITEMPORAL} (id, email, _ts_valid_from, _ts_valid_until) \
             VALUES ('r1', 'a@x.io', 100, 200)"
        ),
    )
    .await;
    exec(
        &server,
        &format!("INSERT INTO {BITEMPORAL} (id, email) VALUES ('r2', 'b@x.io')"),
    )
    .await;

    assert_eq!(ids_valid_at(&server, 150).await, ["r1", "r2"]);
    assert_eq!(ids_valid_at(&server, 250).await, ["r2"]);
    assert_eq!(ids_valid_at(&server, 200).await, ["r2"], "closed-open");
    assert_eq!(versions(&server, "r1").await, [version("a@x.io", 100, 200)]);
    assert_eq!(
        versions(&server, "r2").await,
        [version("b@x.io", i64::MIN, i64::MAX)],
        "a row that names no interval is valid for all time"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_update_keeps_the_interval_unless_it_sets_a_bound() {
    let server = crdt_server().await;
    exec(
        &server,
        &format!(
            "INSERT INTO {BITEMPORAL} (id, email, _ts_valid_from, _ts_valid_until) \
             VALUES ('r1', 'a@x.io', 100, 500)"
        ),
    )
    .await;
    exec(
        &server,
        &format!("UPDATE {BITEMPORAL} SET email = 'b@x.io' WHERE id = 'r1'"),
    )
    .await;
    exec(
        &server,
        &format!("UPDATE {BITEMPORAL} SET _ts_valid_until = 300 WHERE id = 'r1'"),
    )
    .await;

    assert_eq!(
        versions(&server, "r1").await,
        [
            version("a@x.io", 100, 500),
            version("b@x.io", 100, 500),
            version("b@x.io", 100, 300),
        ],
        "each version shows its own interval, and the body keeps its fields"
    );
    assert_eq!(ids_valid_at(&server, 250).await, ["r1"]);
    assert!(ids_valid_at(&server, 400).await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_upsert_replaces_the_interval_it_names_and_keeps_it_otherwise() {
    let server = crdt_server().await;
    exec(
        &server,
        &format!(
            "UPSERT INTO {BITEMPORAL} (id, email, _ts_valid_from, _ts_valid_until) \
             VALUES ('u1', 'a@x.io', 10, 90)"
        ),
    )
    .await;
    exec(
        &server,
        &format!("UPSERT INTO {BITEMPORAL} (id, email) VALUES ('u1', 'b@x.io')"),
    )
    .await;
    exec(
        &server,
        &format!(
            "UPSERT INTO {BITEMPORAL} (id, email, _ts_valid_from, _ts_valid_until) \
             VALUES ('u1', 'c@x.io', 40, 120)"
        ),
    )
    .await;

    assert_eq!(
        versions(&server, "u1").await,
        [
            version("a@x.io", 10, 90),
            version("b@x.io", 10, 90),
            version("c@x.io", 40, 120),
        ]
    );
    assert!(ids_valid_at(&server, 20).await.is_empty());
    assert_eq!(ids_valid_at(&server, 100).await, ["u1"]);
}

/// A CRDT upsert merges the row whether or not its key exists, so a
/// `DO UPDATE SET` clause has no place to run. One that assigns only a
/// valid-time bound is refused as a field assignment is, and the row
/// keeps its version.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_on_conflict_valid_time_assignment_is_refused() {
    let server = crdt_server().await;
    exec(
        &server,
        &format!(
            "INSERT INTO {BITEMPORAL} (id, email, _ts_valid_from, _ts_valid_until) \
             VALUES ('r1', 'a@x.io', 10, 90)"
        ),
    )
    .await;
    let err = server
        .exec(&format!(
            "INSERT INTO {BITEMPORAL} (id, email) VALUES ('r1', 'b@x.io') \
             ON CONFLICT (id) DO UPDATE SET _ts_valid_from = 40"
        ))
        .await
        .expect_err("a CRDT collection runs no DO UPDATE clause");
    assert!(err.contains("ON CONFLICT DO UPDATE"), "{err}");
    assert_eq!(versions(&server, "r1").await, [version("a@x.io", 10, 90)]);
}

/// A transaction stages the interval its UPDATE names, and COMMIT stores it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transactional_update_commits_its_interval() {
    let server = crdt_server().await;
    exec(
        &server,
        &format!(
            "INSERT INTO {BITEMPORAL} (id, email, _ts_valid_from, _ts_valid_until) \
             VALUES ('r1', 'a@x.io', 100, 500)"
        ),
    )
    .await;
    exec(&server, "BEGIN").await;
    exec(
        &server,
        &format!("UPDATE {BITEMPORAL} SET _ts_valid_until = 300 WHERE id = 'r1'"),
    )
    .await;
    exec(&server, "COMMIT").await;

    assert_eq!(
        versions(&server, "r1").await.last(),
        Some(&version("a@x.io", 100, 300))
    );
    assert!(ids_valid_at(&server, 400).await.is_empty());
}

/// The interval rides the WAL record, so a restart replays the version with
/// the interval the live write stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_interval_survives_a_restart() {
    let server = crdt_server().await;
    exec(
        &server,
        &format!(
            "INSERT INTO {BITEMPORAL} (id, email, _ts_valid_from, _ts_valid_until) \
             VALUES ('r1', 'a@x.io', 100, 500)"
        ),
    )
    .await;
    exec(
        &server,
        &format!("UPDATE {BITEMPORAL} SET _ts_valid_until = 200 WHERE id = 'r1'"),
    )
    .await;
    let before = versions(&server, "r1").await;

    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path(dir).await;

    assert_eq!(ids_valid_at(&server, 150).await, ["r1"]);
    assert!(ids_valid_at(&server, 250).await.is_empty());
    // Replay rewrites each version at the key its live write stored.
    assert_eq!(
        versions(&server, "r1").await,
        before,
        "a restart adds no version of the row and moves none"
    );
}
