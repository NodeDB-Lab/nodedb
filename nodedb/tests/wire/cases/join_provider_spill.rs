// SPDX-License-Identifier: BUSL-1.1

//! End-to-end wire integration tests for streaming exchange and grace spill
//! when `HashJoin` inputs route through `ProviderScan` (in-transaction joins,
//! subquery/derived-table joins) under tight `max_scan_result_bytes` and
//! `SpillQuotaTracker` tenant quotas.

use std::path::Path;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::harness::TestServer;

async fn exec(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn simple_error(server: &TestServer, sql: &str) -> (String, String) {
    let error = match server.client.simple_query(sql).await {
        Ok(_) => panic!("expected statement to fail: {sql}"),
        Err(error) => error,
    };
    let db = error
        .as_db_error()
        .unwrap_or_else(|| panic!("{sql}: expected server error, got {error:?}"));
    (db.code().code().to_owned(), db.message().to_owned())
}

async fn fetch_metrics_body(http_port: u16) -> String {
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", http_port))
        .await
        .expect("connect to /metrics");
    let req = b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    stream.write_all(req).await.expect("write metrics request");
    let mut body = String::new();
    stream
        .read_to_string(&mut body)
        .await
        .expect("read metrics response");
    body
}

fn scrape_metric(body: &str, name: &str) -> u64 {
    for line in body.lines() {
        if let Some(rest) = line.strip_prefix(name)
            && rest.starts_with(' ')
            && let Ok(v) = rest.trim().parse::<u64>()
        {
            return v;
        }
    }
    panic!("metric {name} not found in /metrics response: {body}");
}

fn scrape_labeled_metric(body: &str, name: &str, label_substr: &str) -> u64 {
    for line in body.lines() {
        if let Some(rest) = line.strip_prefix(name)
            && rest.starts_with('{')
            && rest.contains(label_substr)
            && let Some((_, value)) = rest.rsplit_once(' ')
            && let Ok(v) = value.trim().parse::<u64>()
        {
            return v;
        }
    }
    panic!("metric {name} with label '{label_substr}' not found in /metrics response: {body}");
}

async fn seed_join_table(
    server: &TestServer,
    collection: &str,
    rows: impl Iterator<Item = (String, usize, String)>,
    pad_len: usize,
) {
    let pad = "x".repeat(pad_len);
    let batch: Vec<(String, usize, String)> = rows.collect();
    for chunk in batch.chunks(200) {
        let values: Vec<String> = chunk
            .iter()
            .map(|(id, k, tag)| format!("('{id}', {k}, '{tag}', '{pad}')"))
            .collect();
        exec(
            server,
            &format!(
                "INSERT INTO {collection} (id, k, tag, pad) VALUES {}",
                values.join(", ")
            ),
        )
        .await;
    }
}

fn collect_spill_files(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
    if !dir.exists() {
        return;
    }
    for entry in
        std::fs::read_dir(dir).unwrap_or_else(|e| panic!("read_dir {}: {e}", dir.display()))
    {
        let entry = entry.unwrap_or_else(|e| panic!("dir entry {}: {e}", dir.display()));
        let path = entry.path();
        if path.is_dir() {
            collect_spill_files(&path, out);
        } else {
            out.push(path);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_txn_and_derived_provider_hash_join_spills_past_scan_budget_cleanly() {
    let server = TestServer::start_with_scan_and_overlay_bytes(24 * 1024, 16 * 1024).await;

    exec(
        &server,
        "CREATE COLLECTION jp_left (id TEXT PRIMARY KEY, k INT, tag TEXT, pad TEXT)",
    )
    .await;
    exec(
        &server,
        "CREATE COLLECTION jp_right (id TEXT PRIMARY KEY, k INT, tag TEXT, pad TEXT)",
    )
    .await;

    // 320 left rows and 360 right rows (~70-80 KiB each >> 24 KiB scan budget).
    // Keys 0..20 match directly; extra right keys 10_000..10_340 force the build
    // side over max_scan_result_bytes while keeping emitted inner rows within it.
    seed_join_table(
        &server,
        "jp_left",
        (0..320).map(|i| (format!("l{i:04}"), i, format!("l_{i}"))),
        180,
    )
    .await;
    seed_join_table(
        &server,
        "jp_right",
        (0..20)
            .map(|i| (format!("r{i:04}"), i, format!("r_{i}")))
            .chain((20..360).map(|i| (format!("r{i:04}"), 10_000 + i, "r_bloat".to_owned()))),
        180,
    )
    .await;

    let metrics_before = fetch_metrics_body(server.http_port).await;
    let spill_bytes_before = scrape_metric(&metrics_before, "nodedb_txn_spill_bytes_total");

    // In-transaction join (routes both sides via txn_join_side -> ProviderScan spill)
    // combined with read-your-own-writes staged insert & update.
    exec(&server, "BEGIN").await;
    exec(
        &server,
        &format!(
            "INSERT INTO jp_right (id, k, tag, pad) VALUES \
             ('r_txn_hit', 25, 'txn_ins', '{p}'), \
             ('r_txn_miss', 30001, 'txn_bloat', '{p}')",
            p = "y".repeat(180)
        ),
    )
    .await;
    exec(
        &server,
        "UPDATE jp_left SET tag = 'l_upd_5' WHERE id = 'l0005'",
    )
    .await;

    let mut rows = server
        .query_rows(
            "SELECT l.id, l.k, l.tag, r.id, r.tag \
             FROM jp_left l INNER JOIN jp_right r ON l.k = r.k",
        )
        .await
        .expect("in-txn HashJoin past max_scan_result_bytes must succeed via spill");
    exec(&server, "COMMIT").await;

    rows.sort_by(|a, b| {
        a[1].parse::<usize>()
            .unwrap()
            .cmp(&b[1].parse::<usize>().unwrap())
    });
    let mut expected: Vec<Vec<String>> = (0..20)
        .map(|i| {
            let ltag = if i == 5 {
                "l_upd_5".to_owned()
            } else {
                format!("l_{i}")
            };
            vec![
                format!("l{i:04}"),
                i.to_string(),
                ltag,
                format!("r{i:04}"),
                format!("r_{i}"),
            ]
        })
        .collect();
    expected.push(vec![
        "l0025".to_owned(),
        "25".to_owned(),
        "l_25".to_owned(),
        "r_txn_hit".to_owned(),
        "txn_ins".to_owned(),
    ]);
    assert_eq!(rows, expected);

    // Subquery/derived-table HashJoin in autocommit (Gather -> ProviderScan spill).
    let derived_rows = server
        .query_rows(
            "SELECT l.k, r.id \
             FROM (SELECT id, k, tag, pad FROM jp_left) l \
             INNER JOIN (SELECT id, k, tag, pad FROM jp_right) r ON l.k = r.k \
             WHERE l.k = 25",
        )
        .await
        .expect("derived ProviderScan HashJoin past scan budget must succeed");
    assert_eq!(
        derived_rows,
        vec![vec!["25".to_owned(), "r_txn_hit".to_owned()]]
    );

    // In-transaction LEFT JOIN with LIMIT bounds output while spilling both inputs.
    exec(&server, "BEGIN").await;
    let left_limited = server
        .query_rows("SELECT l.id, r.id FROM jp_left l LEFT JOIN jp_right r ON l.k = r.k LIMIT 30")
        .await
        .expect("in-txn LEFT JOIN with LIMIT must spill cleanly");
    assert_eq!(left_limited.len(), 30);
    exec(&server, "COMMIT").await;

    let metrics_after = fetch_metrics_body(server.http_port).await;
    let spill_bytes_after = scrape_metric(&metrics_after, "nodedb_txn_spill_bytes_total");
    assert!(
        spill_bytes_after > spill_bytes_before,
        "expected join spills to increment nodedb_txn_spill_bytes_total \
         (before={spill_bytes_before}, after={spill_bytes_after})"
    );
    assert_eq!(
        scrape_metric(&metrics_after, "nodedb_txn_spill_active_bytes"),
        0,
        "nodedb_txn_spill_active_bytes must return to 0 after join finishes"
    );

    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;

    let mut leftover_files = Vec::new();
    collect_spill_files(&dir.path().join("join-spill"), &mut leftover_files);
    assert!(
        leftover_files.is_empty(),
        "expected zero orphan join-spill files, found {leftover_files:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_txn_provider_join_quota_exceeded_returns_54000_and_cleans_up() {
    let server = TestServer::start_with_scan_and_overlay_bytes(24 * 1024, 16 * 1024).await;

    exec(&server, "CREATE TENANT join_spill_t ID 2").await;
    exec(&server, "SET TENANT = 'join_spill_t'").await;

    exec(
        &server,
        "CREATE COLLECTION jq_left (id TEXT PRIMARY KEY, k INT, tag TEXT, pad TEXT)",
    )
    .await;
    exec(
        &server,
        "CREATE COLLECTION jq_right (id TEXT PRIMARY KEY, k INT, tag TEXT, pad TEXT)",
    )
    .await;

    seed_join_table(
        &server,
        "jq_left",
        (0..260).map(|i| (format!("l{i:04}"), i, "lt".to_owned())),
        180,
    )
    .await;
    seed_join_table(
        &server,
        "jq_right",
        (0..260).map(|i| (format!("r{i:04}"), i, "rt".to_owned())),
        180,
    )
    .await;

    exec(
        &server,
        "ALTER TENANT join_spill_t SET QUOTA max_spill_bytes = 8192",
    )
    .await;

    let before = fetch_metrics_body(server.http_port).await;
    let rejections_before = scrape_metric(&before, "nodedb_txn_spill_quota_rejections_total");

    exec(&server, "BEGIN").await;
    let (sqlstate, msg) = simple_error(
        &server,
        "SELECT l.id, r.id FROM jq_left l INNER JOIN jq_right r ON l.k = r.k LIMIT 20",
    )
    .await;
    assert_eq!(sqlstate, "54000", "expected SQLSTATE 54000, got {msg}");
    exec(&server, "ROLLBACK").await;

    let after = fetch_metrics_body(server.http_port).await;
    let rejections_after = scrape_metric(&after, "nodedb_txn_spill_quota_rejections_total");
    assert!(
        rejections_after > rejections_before,
        "expected spill quota rejections to increase (before={rejections_before}, after={rejections_after})"
    );
    assert_eq!(scrape_metric(&after, "nodedb_txn_spill_active_bytes"), 0);
    assert_eq!(
        scrape_labeled_metric(&after, "nodedb_tenant_spill_active_bytes", "tenant=\"2\""),
        0
    );

    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;

    let mut leftover_files = Vec::new();
    collect_spill_files(&dir.path().join("join-spill"), &mut leftover_files);
    assert!(
        leftover_files.is_empty(),
        "expected zero orphan join-spill files after quota error, found {leftover_files:?}"
    );
}
