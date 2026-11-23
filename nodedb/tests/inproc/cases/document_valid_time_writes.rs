// SPDX-License-Identifier: BUSL-1.1

//! Valid time on writes to bitemporal document collections, schemaless and
//! strict. An INSERT or UPSERT sets the row's interval. An UPDATE keeps the
//! prior version's interval unless it sets a bound. `AS OF VALID TIME t`
//! reads the version whose interval holds `t`.

use nodedb_test_support::pgwire_harness::TestServer;

const ENGINES: [&str; 2] = ["document_schemaless", "document_strict"];

async fn create(srv: &TestServer, name: &str, engine: &str) {
    srv.exec(&format!(
        "CREATE COLLECTION {name} (id STRING PRIMARY KEY, v STRING) \
         WITH (engine='{engine}', bitemporal=true)"
    ))
    .await
    .unwrap_or_else(|e| panic!("create {name} on {engine}: {e}"));
}

/// The ids `AS OF VALID TIME at` reads from `name`.
async fn ids_valid_at(srv: &TestServer, name: &str, at: i64) -> Vec<String> {
    let mut ids: Vec<String> = srv
        .query_named_rows(&format!("SELECT id FROM {name} AS OF VALID TIME {at}"))
        .await
        .unwrap_or_else(|e| panic!("valid-time read of {name} at {at}: {e}"))
        .into_iter()
        .filter_map(|row| row.get("id").cloned())
        .collect();
    ids.sort();
    ids
}

/// Every version of `id` in `name`, oldest first, as `(v, from, until)`.
async fn versions(srv: &TestServer, name: &str, id: &str) -> Vec<(String, i64, i64)> {
    let mut rows = srv
        .query_named_rows(&format!(
            "SELECT * FROM {name} AS OF SYSTEM TIME NULL WHERE id = '{id}'"
        ))
        .await
        .unwrap_or_else(|e| panic!("audit read of {name}: {e}"));
    let int = |row: &std::collections::HashMap<String, String>, column: &str| -> i64 {
        row.get(column)
            .and_then(|text| text.parse().ok())
            .unwrap_or_else(|| panic!("{column} is not an integer in {row:?}"))
    };
    rows.sort_by_key(|row| int(row, "_ts_system"));
    rows.iter()
        .map(|row| {
            (
                row.get("v").cloned().unwrap_or_default(),
                int(row, "_ts_valid_from"),
                int(row, "_ts_valid_until"),
            )
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_inserted_interval_bounds_the_valid_time_read() {
    let srv = TestServer::start().await;
    for engine in ENGINES {
        let name = format!("vt_insert_{engine}");
        create(&srv, &name, engine).await;
        srv.exec(&format!(
            "INSERT INTO {name} (id, v, _ts_valid_from, _ts_valid_until) \
             VALUES ('r1', 'a', 100, 200)"
        ))
        .await
        .unwrap_or_else(|e| panic!("{engine}: insert: {e}"));

        assert_eq!(ids_valid_at(&srv, &name, 150).await, ["r1"], "{engine}");
        assert!(ids_valid_at(&srv, &name, 99).await.is_empty(), "{engine}");
        assert!(
            ids_valid_at(&srv, &name, 200).await.is_empty(),
            "{engine}: the interval is closed-open"
        );
        assert_eq!(
            versions(&srv, &name, "r1").await,
            [("a".to_string(), 100, 200)],
            "{engine}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_update_keeps_the_interval_unless_it_sets_a_bound() {
    let srv = TestServer::start().await;
    for engine in ENGINES {
        let name = format!("vt_update_{engine}");
        create(&srv, &name, engine).await;
        srv.exec(&format!(
            "INSERT INTO {name} (id, v, _ts_valid_from, _ts_valid_until) \
             VALUES ('r1', 'a', 100, 500)"
        ))
        .await
        .unwrap_or_else(|e| panic!("{engine}: insert: {e}"));
        srv.exec(&format!("UPDATE {name} SET v = 'b' WHERE id = 'r1'"))
            .await
            .unwrap_or_else(|e| panic!("{engine}: update without bounds: {e}"));
        srv.exec(&format!(
            "UPDATE {name} SET _ts_valid_until = 300 WHERE id = 'r1'"
        ))
        .await
        .unwrap_or_else(|e| panic!("{engine}: update closing the interval: {e}"));

        assert_eq!(
            versions(&srv, &name, "r1").await,
            [
                ("a".to_string(), 100, 500),
                ("b".to_string(), 100, 500),
                ("b".to_string(), 100, 300),
            ],
            "{engine}: each version shows its own interval"
        );
        assert_eq!(ids_valid_at(&srv, &name, 250).await, ["r1"], "{engine}");
        assert!(
            ids_valid_at(&srv, &name, 400).await.is_empty(),
            "{engine}: the closed interval ends at 300"
        );
    }
}

/// A transaction stages no valid-time change, so its UPDATE keeps the
/// committed interval and its INSERT is valid for all time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transactional_write_keeps_the_committed_interval() {
    let srv = TestServer::start().await;
    for engine in ENGINES {
        let name = format!("vt_txn_{engine}");
        create(&srv, &name, engine).await;
        srv.exec(&format!(
            "INSERT INTO {name} (id, v, _ts_valid_from, _ts_valid_until) \
             VALUES ('r1', 'a', 100, 500)"
        ))
        .await
        .unwrap_or_else(|e| panic!("{engine}: insert: {e}"));
        srv.exec("BEGIN").await.expect("BEGIN");
        srv.exec(&format!("UPDATE {name} SET v = 'b' WHERE id = 'r1'"))
            .await
            .unwrap_or_else(|e| panic!("{engine}: update in txn: {e}"));
        srv.exec(&format!("INSERT INTO {name} (id, v) VALUES ('r2', 'c')"))
            .await
            .unwrap_or_else(|e| panic!("{engine}: insert in txn: {e}"));
        srv.exec("COMMIT").await.expect("COMMIT");

        assert_eq!(
            versions(&srv, &name, "r1").await.last(),
            Some(&("b".to_string(), 100, 500)),
            "{engine}"
        );
        assert_eq!(
            versions(&srv, &name, "r2").await,
            [("c".to_string(), i64::MIN, i64::MAX)],
            "{engine}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transactional_insert_commits_its_interval() {
    let srv = TestServer::start().await;
    for engine in ENGINES {
        let name = format!("vt_txn_insert_{engine}");
        create(&srv, &name, engine).await;
        srv.exec("BEGIN").await.expect("BEGIN");
        srv.exec(&format!(
            "INSERT INTO {name} (id, v, _ts_valid_from, _ts_valid_until) \
             VALUES ('r1', 'a', 100, 200)"
        ))
        .await
        .unwrap_or_else(|e| panic!("{engine}: insert in txn: {e}"));
        srv.exec("COMMIT").await.expect("COMMIT");

        assert_eq!(ids_valid_at(&srv, &name, 150).await, ["r1"], "{engine}");
        assert!(ids_valid_at(&srv, &name, 99).await.is_empty(), "{engine}");
        assert!(ids_valid_at(&srv, &name, 200).await.is_empty(), "{engine}");
        assert_eq!(
            versions(&srv, &name, "r1").await,
            [("a".to_string(), 100, 200)],
            "{engine}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transactional_update_closes_the_interval() {
    let srv = TestServer::start().await;
    for engine in ENGINES {
        let name = format!("vt_txn_close_{engine}");
        create(&srv, &name, engine).await;
        srv.exec(&format!(
            "INSERT INTO {name} (id, v, _ts_valid_from, _ts_valid_until) \
             VALUES ('r1', 'a', 100, 500)"
        ))
        .await
        .unwrap_or_else(|e| panic!("{engine}: insert: {e}"));
        srv.exec("BEGIN").await.expect("BEGIN");
        srv.exec(&format!(
            "UPDATE {name} SET _ts_valid_until = 300 WHERE id = 'r1'"
        ))
        .await
        .unwrap_or_else(|e| panic!("{engine}: close in txn: {e}"));
        srv.exec(&format!("UPDATE {name} SET v = 'b' WHERE id = 'r1'"))
            .await
            .unwrap_or_else(|e| panic!("{engine}: update in txn: {e}"));
        srv.exec("COMMIT").await.expect("COMMIT");

        assert_eq!(
            versions(&srv, &name, "r1").await.last(),
            Some(&("b".to_string(), 100, 300)),
            "{engine}: the later update keeps the staged interval"
        );
        assert_eq!(ids_valid_at(&srv, &name, 250).await, ["r1"], "{engine}");
        assert!(ids_valid_at(&srv, &name, 400).await.is_empty(), "{engine}");
    }
}

/// A staged delete leaves the key with no current version, so the
/// re-insert never inherits the committed interval.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transactional_delete_then_insert_is_valid_for_all_time() {
    let srv = TestServer::start().await;
    for engine in ENGINES {
        let name = format!("vt_txn_reinsert_{engine}");
        create(&srv, &name, engine).await;
        srv.exec(&format!(
            "INSERT INTO {name} (id, v, _ts_valid_from, _ts_valid_until) \
             VALUES ('r1', 'a', 100, 200)"
        ))
        .await
        .unwrap_or_else(|e| panic!("{engine}: insert: {e}"));
        srv.exec("BEGIN").await.expect("BEGIN");
        srv.exec(&format!("DELETE FROM {name} WHERE id = 'r1'"))
            .await
            .unwrap_or_else(|e| panic!("{engine}: delete in txn: {e}"));
        srv.exec(&format!("INSERT INTO {name} (id, v) VALUES ('r1', 'b')"))
            .await
            .unwrap_or_else(|e| panic!("{engine}: re-insert in txn: {e}"));
        srv.exec("COMMIT").await.expect("COMMIT");

        assert_eq!(
            versions(&srv, &name, "r1").await.last(),
            Some(&("b".to_string(), i64::MIN, i64::MAX)),
            "{engine}"
        );
        assert_eq!(ids_valid_at(&srv, &name, 500).await, ["r1"], "{engine}");
    }
}

/// A valid-time read inside the transaction judges each staged row by its
/// staged interval, before COMMIT.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transaction_reads_its_staged_rows_as_of_valid_time() {
    let srv = TestServer::start().await;
    for engine in ENGINES {
        let name = format!("vt_txn_asof_{engine}");
        create(&srv, &name, engine).await;
        srv.exec(&format!(
            "INSERT INTO {name} (id, v, _ts_valid_from, _ts_valid_until) \
             VALUES ('r1', 'a', 100, 500)"
        ))
        .await
        .unwrap_or_else(|e| panic!("{engine}: insert: {e}"));
        srv.exec("BEGIN").await.expect("BEGIN");
        srv.exec(&format!(
            "INSERT INTO {name} (id, v, _ts_valid_from, _ts_valid_until) \
             VALUES ('r2', 'b', 100, 200)"
        ))
        .await
        .unwrap_or_else(|e| panic!("{engine}: insert in txn: {e}"));
        srv.exec(&format!(
            "UPDATE {name} SET _ts_valid_until = 300 WHERE id = 'r1'"
        ))
        .await
        .unwrap_or_else(|e| panic!("{engine}: close in txn: {e}"));

        assert_eq!(
            ids_valid_at(&srv, &name, 150).await,
            ["r1", "r2"],
            "{engine}"
        );
        assert_eq!(
            ids_valid_at(&srv, &name, 250).await,
            ["r1"],
            "{engine}: r2's staged interval ends at 200"
        );
        assert!(
            ids_valid_at(&srv, &name, 400).await.is_empty(),
            "{engine}: r1's staged interval ends at 300"
        );
        srv.exec("COMMIT").await.expect("COMMIT");
        assert_eq!(
            ids_valid_at(&srv, &name, 150).await,
            ["r1", "r2"],
            "{engine}"
        );
        assert!(ids_valid_at(&srv, &name, 400).await.is_empty(), "{engine}");
    }
}

/// The transaction's audit read shows its staged row with the staged
/// interval, as the newest version. A staged delete closes its row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transaction_reads_its_staged_interval() {
    let srv = TestServer::start().await;
    for engine in ENGINES {
        let name = format!("vt_txn_ryow_{engine}");
        create(&srv, &name, engine).await;
        srv.exec(&format!(
            "INSERT INTO {name} (id, v, _ts_valid_from, _ts_valid_until) \
             VALUES ('r1', 'a', 100, 500)"
        ))
        .await
        .unwrap_or_else(|e| panic!("{engine}: insert: {e}"));
        srv.exec("BEGIN").await.expect("BEGIN");
        srv.exec(&format!(
            "UPDATE {name} SET v = 'b', _ts_valid_until = 300 WHERE id = 'r1'"
        ))
        .await
        .unwrap_or_else(|e| panic!("{engine}: update in txn: {e}"));
        srv.exec(&format!(
            "INSERT INTO {name} (id, v, _ts_valid_from, _ts_valid_until) \
             VALUES ('r2', 'c', 10, 20)"
        ))
        .await
        .unwrap_or_else(|e| panic!("{engine}: insert in txn: {e}"));

        assert_eq!(
            versions(&srv, &name, "r1").await,
            [("a".to_string(), 100, 500), ("b".to_string(), 100, 300)],
            "{engine}: the staged version follows the committed one"
        );
        assert_eq!(
            versions(&srv, &name, "r2").await,
            [("c".to_string(), 10, 20)],
            "{engine}"
        );
        srv.exec("ROLLBACK").await.expect("ROLLBACK");
        assert_eq!(
            versions(&srv, &name, "r1").await,
            [("a".to_string(), 100, 500)],
            "{engine}: a rollback leaves only the committed version"
        );
    }
}

/// A staged delete adds a delete version after the committed one in the
/// transaction's audit read. The committed version stays in the read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transaction_audit_read_shows_its_staged_delete() {
    let srv = TestServer::start().await;
    for engine in ENGINES {
        let name = format!("vt_txn_delete_{engine}");
        create(&srv, &name, engine).await;
        srv.exec(&format!(
            "INSERT INTO {name} (id, v, _ts_valid_from, _ts_valid_until) \
             VALUES ('r1', 'a', 100, 500)"
        ))
        .await
        .unwrap_or_else(|e| panic!("{engine}: insert: {e}"));
        srv.exec("BEGIN").await.expect("BEGIN");
        srv.exec(&format!("DELETE FROM {name} WHERE id = 'r1'"))
            .await
            .unwrap_or_else(|e| panic!("{engine}: delete in txn: {e}"));
        assert_eq!(
            versions(&srv, &name, "r1").await,
            [
                ("a".to_string(), 100, 500),
                ("a".to_string(), i64::MIN, i64::MIN),
            ],
            "{engine}: the delete version closes the committed one"
        );
        srv.exec("ROLLBACK").await.expect("ROLLBACK");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_upsert_sets_the_interval_and_on_conflict_assigns_one_bound() {
    let srv = TestServer::start().await;
    for engine in ENGINES {
        let name = format!("vt_upsert_{engine}");
        create(&srv, &name, engine).await;
        srv.exec(&format!(
            "UPSERT INTO {name} (id, v, _ts_valid_from, _ts_valid_until) \
             VALUES ('r1', 'a', 10, 90)"
        ))
        .await
        .unwrap_or_else(|e| panic!("{engine}: upsert insert: {e}"));
        srv.exec(&format!(
            "INSERT INTO {name} (id, v) VALUES ('r1', 'ignored') \
             ON CONFLICT (id) DO UPDATE SET _ts_valid_from = 40"
        ))
        .await
        .unwrap_or_else(|e| panic!("{engine}: on conflict assign: {e}"));

        let history = versions(&srv, &name, "r1").await;
        assert_eq!(
            history.first(),
            Some(&("a".to_string(), 10, 90)),
            "{engine}: {history:?}"
        );
        assert_eq!(
            history.last(),
            Some(&("a".to_string(), 40, 90)),
            "{engine}: the conflict keeps the unassigned bound: {history:?}"
        );
        assert!(ids_valid_at(&srv, &name, 20).await.is_empty(), "{engine}");
        assert_eq!(ids_valid_at(&srv, &name, 50).await, ["r1"], "{engine}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_interval_survives_a_restart() {
    let srv = TestServer::start().await;
    for engine in ENGINES {
        let name = format!("vt_restart_{engine}");
        create(&srv, &name, engine).await;
        srv.exec(&format!(
            "INSERT INTO {name} (id, v, _ts_valid_from, _ts_valid_until) \
             VALUES ('r1', 'a', 100, 200)"
        ))
        .await
        .unwrap_or_else(|e| panic!("{engine}: insert: {e}"));
    }
    let (srv, dir) = srv.take_dir();
    srv.graceful_shutdown().await;
    let (srv, _dir) = TestServer::open_on_path(dir).await;
    for engine in ENGINES {
        let name = format!("vt_restart_{engine}");
        assert_eq!(
            versions(&srv, &name, "r1").await,
            [("a".to_string(), 100, 200)],
            "{engine}"
        );
        assert_eq!(ids_valid_at(&srv, &name, 150).await, ["r1"], "{engine}");
        assert!(ids_valid_at(&srv, &name, 250).await.is_empty(), "{engine}");
    }
}
