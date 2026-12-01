// SPDX-License-Identifier: BUSL-1.1

//! End-to-end wire integration tests for per-tenant spill quota enforcement,
//! Prometheus spill metrics, and restart durability across spilled
//! `INSERT ... SELECT`, `MERGE`, and `UPDATE ... FROM`.

use std::path::Path;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::harness::TestServer;

const PAGE_ROWS: usize = 4_096;

async fn exec(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn exec_count(server: &TestServer, sql: &str) -> u64 {
    server
        .client
        .execute(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

async fn count_of(server: &TestServer, collection: &str) -> usize {
    let rows = server
        .query_text(&format!("SELECT COUNT(*) FROM {collection}"))
        .await
        .unwrap_or_else(|e| panic!("count {collection}: {e}"));
    rows.first()
        .and_then(|n| n.parse().ok())
        .unwrap_or_else(|| panic!("count {collection}: {rows:?}"))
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

async fn seed_rows(
    server: &TestServer,
    collection: &str,
    range: std::ops::Range<usize>,
    n_offset: usize,
    tag: &str,
    width: usize,
) {
    let pad = "x".repeat(width);
    let mut start = range.start;
    while start < range.end {
        let end = (start + 250).min(range.end);
        let values: Vec<String> = (start..end)
            .map(|i| format!("('r{i:05}', {}, '{tag}', '{pad}')", i + n_offset))
            .collect();
        exec(
            server,
            &format!(
                "INSERT INTO {collection} (id, n, tag, b) VALUES {}",
                values.join(", ")
            ),
        )
        .await;
        start = end;
    }
}

fn assert_no_spill_artifacts(spill_root: &Path) {
    if !spill_root.exists() {
        return;
    }
    let entries: Vec<_> = std::fs::read_dir(spill_root)
        .unwrap_or_else(|e| panic!("read_dir {}: {e}", spill_root.display()))
        .collect();
    assert!(
        entries.is_empty(),
        "expected zero orphan spill entries under {}, found {entries:?}",
        spill_root.display()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn alter_tenant_max_spill_bytes_enforces_54000_and_releases_active_bytes() {
    let server = TestServer::start_with_scan_and_overlay_bytes(64 * 1024, 16 * 1024).await;

    exec(&server, "CREATE TENANT spill_quota_t ID 2").await;
    exec(&server, "SET TENANT = 'spill_quota_t'").await;

    exec(
        &server,
        "CREATE COLLECTION sq_src (id TEXT PRIMARY KEY, n INT, tag TEXT, b TEXT)",
    )
    .await;
    exec(
        &server,
        "CREATE COLLECTION sq_dst (id TEXT PRIMARY KEY, n INT, tag TEXT, b TEXT)",
    )
    .await;

    let count = 1_500usize;
    seed_rows(&server, "sq_src", 0..count, 0, "seed", 160).await;

    exec(
        &server,
        "ALTER TENANT spill_quota_t SET QUOTA max_spill_bytes = 16384",
    )
    .await;

    let before_metrics = fetch_metrics_body(server.http_port).await;
    let rejections_before =
        scrape_metric(&before_metrics, "nodedb_txn_spill_quota_rejections_total");

    let (code, message) = simple_error(
        &server,
        "INSERT INTO sq_dst (id, n, tag, b) SELECT id, n, tag, b FROM sq_src",
    )
    .await;
    assert_eq!(
        code, "54000",
        "expected SQLSTATE 54000, got {code}: {message}"
    );
    assert_eq!(
        count_of(&server, "sq_dst").await,
        0,
        "quota refusal must leave 0 rows committed"
    );

    let after_refusal = fetch_metrics_body(server.http_port).await;
    let rejections_after = scrape_metric(&after_refusal, "nodedb_txn_spill_quota_rejections_total");
    assert!(
        rejections_after > rejections_before && rejections_after >= 1,
        "expected nodedb_txn_spill_quota_rejections_total >= 1 \
         (before={rejections_before}, after={rejections_after})"
    );
    assert_eq!(
        scrape_metric(&after_refusal, "nodedb_txn_spill_active_bytes"),
        0,
        "nodedb_txn_spill_active_bytes must return to 0 after refusal"
    );
    assert_eq!(
        scrape_labeled_metric(
            &after_refusal,
            "nodedb_tenant_spill_active_bytes",
            "tenant=\"2\""
        ),
        0,
        "tenant 2 active spill gauge must return to 0 after refusal"
    );

    exec(
        &server,
        "ALTER TENANT spill_quota_t SET QUOTA max_spill_bytes = 67108864",
    )
    .await;
    let bytes_before_commit = scrape_metric(&after_refusal, "nodedb_txn_spill_bytes_total");

    let inserted = exec_count(
        &server,
        "INSERT INTO sq_dst (id, n, tag, b) SELECT id, n, tag, b FROM sq_src",
    )
    .await;
    assert_eq!(inserted, count as u64);
    for (id, expected_n) in [("r00000", "0"), ("r00750", "750"), ("r01499", "1499")] {
        let found = server
            .query_text(&format!("SELECT n FROM sq_dst WHERE id = '{id}'"))
            .await
            .unwrap_or_else(|e| panic!("probe sq_dst {id}: {e}"));
        assert_eq!(found, vec![expected_n.to_string()]);
    }

    let after_commit = fetch_metrics_body(server.http_port).await;
    let bytes_after_commit = scrape_metric(&after_commit, "nodedb_txn_spill_bytes_total");
    assert!(
        bytes_after_commit > bytes_before_commit && bytes_after_commit > 0,
        "expected nodedb_txn_spill_bytes_total > 0 and increased after commit \
         (before={bytes_before_commit}, after={bytes_after_commit})"
    );
    assert_eq!(
        scrape_metric(&after_commit, "nodedb_txn_spill_active_bytes"),
        0,
        "nodedb_txn_spill_active_bytes must return to 0 after commit"
    );
    assert_eq!(
        scrape_labeled_metric(
            &after_commit,
            "nodedb_tenant_spill_active_bytes",
            "tenant=\"2\""
        ),
        0,
        "tenant 2 active spill gauge must return to 0 after commit"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spilled_insert_select_merge_and_update_from_survive_restart() {
    let server = TestServer::start_with_scan_and_overlay_bytes(64 * 1024, 16 * 1024).await;

    exec(
        &server,
        "CREATE COLLECTION sp_is_src (id TEXT PRIMARY KEY, n INT, tag TEXT, b TEXT)",
    )
    .await;
    exec(
        &server,
        "CREATE COLLECTION sp_is_dst (id TEXT PRIMARY KEY, n INT, tag TEXT, b TEXT)",
    )
    .await;
    let is_count = PAGE_ROWS + 404; // 4_500 rows > 1 scan page, > 64 KiB scan, >> 16 KiB overlay
    seed_rows(&server, "sp_is_src", 0..is_count, 0, "is_src", 48).await;

    let copied = exec_count(
        &server,
        "INSERT INTO sp_is_dst (id, n, tag, b) SELECT id, n, tag, b FROM sp_is_src",
    )
    .await;
    assert_eq!(copied, is_count as u64);

    exec(
        &server,
        "CREATE COLLECTION sp_m_tgt (id TEXT PRIMARY KEY, n INT, tag TEXT, b TEXT)",
    )
    .await;
    exec(
        &server,
        "CREATE COLLECTION sp_m_src (id TEXT PRIMARY KEY, n INT, tag TEXT, b TEXT)",
    )
    .await;
    seed_rows(&server, "sp_m_tgt", 0..1_000, 0, "orig", 48).await;
    let src_end = PAGE_ROWS + 500; // 4_596
    seed_rows(&server, "sp_m_src", 0..750, 10_000, "src", 48).await;
    seed_rows(&server, "sp_m_src", 1_000..src_end, 10_000, "src", 48).await;

    let merged = exec_count(
        &server,
        "MERGE INTO sp_m_tgt t \
         USING sp_m_src s ON t.id = s.id \
         WHEN MATCHED AND n >= 500 THEN DELETE \
         WHEN MATCHED THEN UPDATE SET n = s.n, tag = 'merged_upd', b = s.b \
         WHEN NOT MATCHED THEN INSERT (id, n, tag, b) VALUES (s.id, s.n, 'merged_ins', s.b) \
         WHEN NOT MATCHED BY SOURCE THEN DELETE",
    )
    .await;
    let expected_surviving = 500 + (src_end - 1_000);
    assert_eq!(merged, (500 + 250 + 250 + (src_end - 1_000)) as u64);

    let updated = exec_count(
        &server,
        "UPDATE sp_m_tgt SET n = sp_m_src.n + 50000, tag = 'uf_done' \
         FROM sp_m_src WHERE sp_m_tgt.id = sp_m_src.id",
    )
    .await;
    assert_eq!(updated, expected_surviving as u64);

    let pre_metrics = fetch_metrics_body(server.http_port).await;
    assert!(
        scrape_metric(&pre_metrics, "nodedb_txn_spill_bytes_total") > 0,
        "expected spilled statements to emit nodedb_txn_spill_bytes_total > 0"
    );
    assert_eq!(
        scrape_metric(&pre_metrics, "nodedb_txn_spill_active_bytes"),
        0
    );

    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, dir) = TestServer::open_on_path(dir).await;

    assert_no_spill_artifacts(&dir.path().join("txn-spill"));

    let mut is_rows = server
        .query_rows("SELECT id, n FROM sp_is_dst")
        .await
        .expect("read sp_is_dst after restart");
    is_rows.sort_by(|a, b| a[0].cmp(&b[0]));
    let expected_is: Vec<Vec<String>> = (0..is_count)
        .map(|i| vec![format!("r{i:05}"), i.to_string()])
        .collect();
    assert_eq!(
        is_rows, expected_is,
        "all INSERT ... SELECT rows survive WAL replay"
    );

    let mut m_rows = server
        .query_rows("SELECT id, n, tag FROM sp_m_tgt")
        .await
        .expect("read sp_m_tgt after restart");
    m_rows.sort_by(|a, b| a[0].cmp(&b[0]));
    let expected_m: Vec<Vec<String>> = (0..500)
        .chain(1_000..src_end)
        .map(|i| {
            vec![
                format!("r{i:05}"),
                (i + 60_000).to_string(),
                "uf_done".to_owned(),
            ]
        })
        .collect();
    assert_eq!(m_rows.len(), expected_surviving);
    assert_eq!(
        m_rows, expected_m,
        "all MERGE + UPDATE ... FROM rows survive WAL replay and deleted rows remain absent"
    );
}
