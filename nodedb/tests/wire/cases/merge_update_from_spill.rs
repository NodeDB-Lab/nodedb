// SPDX-License-Identifier: BUSL-1.1

//! End-to-end wire integration coverage for `MERGE` and `UPDATE ... FROM`
//! streaming via `StageSourcePage` + Data-Plane grace-hash classify across
//! scan and overlay memory limits.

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

async fn probe_row(server: &TestServer, collection: &str, id: &str) -> Vec<String> {
    server
        .query_text_joined(&format!(
            "SELECT id, n, tag FROM {collection} WHERE id = '{id}'"
        ))
        .await
        .unwrap_or_else(|e| panic!("probe {collection}.{id}: {e}"))
}

async fn has_any_with_tag(server: &TestServer, collection: &str, where_clause: &str) -> bool {
    let rows = server
        .query_text(&format!(
            "SELECT id FROM {collection} WHERE {where_clause} LIMIT 1"
        ))
        .await
        .unwrap_or_else(|e| panic!("probe {collection} ({where_clause}): {e}"));
    !rows.is_empty()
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

async fn seed_kv_like_rows(
    server: &TestServer,
    collection: &str,
    range: std::ops::Range<usize>,
    n_offset: usize,
    payload_width: usize,
) {
    let pad = "x".repeat(payload_width);
    let mut start = range.start;
    while start < range.end {
        let end = (start + 500).min(range.end);
        let values: Vec<String> = (start..end)
            .map(|i| format!("('r{i:05}', {}, 'orig', '{pad}')", i + n_offset))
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

/// Large `MERGE` (UPDATE, matched DELETE, NOT MATCHED INSERT, NOT MATCHED BY
/// SOURCE DELETE) followed by `UPDATE ... FROM ... RETURNING` exceeding both
/// `max_scan_result_bytes` (128 KiB) and `max_txn_overlay_bytes` (32 KiB)
/// and spanning >1 source page (`PAGE_ROWS`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_merge_and_update_from_past_scan_and_overlay_budgets() {
    let server = TestServer::start_with_scan_and_overlay_bytes(128 * 1024, 32 * 1024).await;
    exec(
        &server,
        "CREATE COLLECTION muf_tgt (id TEXT PRIMARY KEY, n INT, tag TEXT, b TEXT)",
    )
    .await;
    exec(
        &server,
        "CREATE COLLECTION muf_src (id TEXT PRIMARY KEY, n INT, tag TEXT, b TEXT)",
    )
    .await;

    // Target holds:
    // - r00000..r01000: matched by source -> updated
    // - r01000..r01500: matched by source with n >= 1000 -> deleted by WHEN MATCHED AND
    // - r01500..r02000: not in source -> deleted by WHEN NOT MATCHED BY SOURCE
    seed_kv_like_rows(&server, "muf_tgt", 0..2000, 0, 48).await;

    // Source holds (> 1 page & > 128 KiB):
    // - r00000..r01500: n = i + 10_000 (0..1000 update, 1000..1500 matched-delete via target.n)
    // - r02000..(PAGE_ROWS + 1000): unmatched -> inserted
    let src_end = PAGE_ROWS + 1000;
    seed_kv_like_rows(&server, "muf_src", 0..1500, 10_000, 48).await;
    seed_kv_like_rows(&server, "muf_src", 2000..src_end, 10_000, 48).await;

    let merged = exec_count(
        &server,
        "MERGE INTO muf_tgt t \
         USING muf_src s ON t.id = s.id \
         WHEN MATCHED AND n >= 1000 THEN DELETE \
         WHEN MATCHED THEN UPDATE SET n = s.n, tag = 'merged_upd', b = s.b \
         WHEN NOT MATCHED THEN INSERT (id, n, tag, b) VALUES (s.id, s.n, 'merged_ins', s.b) \
         WHEN NOT MATCHED BY SOURCE THEN DELETE",
    )
    .await;

    let expected_surviving = 1000 + (src_end - 2000);
    let expected_merged = (1000 + 500 + 500 + (src_end - 2000)) as u64;
    assert_eq!(merged, expected_merged, "all MERGE arms accounted for");
    assert_eq!(
        probe_row(&server, "muf_tgt", "r00000").await,
        vec!["r00000\t10000\tmerged_upd".to_owned()]
    );
    assert_eq!(
        probe_row(&server, "muf_tgt", "r00999").await,
        vec!["r00999\t10999\tmerged_upd".to_owned()]
    );
    assert_eq!(
        probe_row(&server, "muf_tgt", "r02000").await,
        vec!["r02000\t12000\tmerged_ins".to_owned()]
    );
    assert_eq!(
        probe_row(&server, "muf_tgt", &format!("r{:05}", src_end - 1)).await,
        vec![format!(
            "r{:05}\t{}\tmerged_ins",
            src_end - 1,
            src_end - 1 + 10_000
        )]
    );
    assert_eq!(
        probe_row(&server, "muf_tgt", "r01200").await,
        Vec::<String>::new(),
        "matched-delete row must be deleted"
    );
    assert_eq!(
        probe_row(&server, "muf_tgt", "r01800").await,
        Vec::<String>::new(),
        "not-matched-by-source row must be deleted"
    );

    // Now run UPDATE ... FROM ... RETURNING across the large source (> 128 KiB & > 32 KiB overlay).
    let returned = server
        .query_rows(
            "UPDATE muf_tgt SET n = muf_src.n + 50000, tag = 'uf_ret' \
             FROM muf_src WHERE muf_tgt.id = muf_src.id \
             RETURNING id, tag",
        )
        .await
        .expect("spilled UPDATE ... FROM ... RETURNING");
    assert_eq!(returned.len(), expected_surviving);
    assert!(
        returned.iter().all(|row| row[1] == "uf_ret"),
        "all surviving matched rows must return post-image"
    );
    assert_eq!(
        server
            .query_text(&format!(
                "SELECT n FROM muf_tgt WHERE id = 'r{:05}'",
                src_end - 1
            ))
            .await
            .expect("tail probe"),
        vec![((src_end - 1) + 60_000).to_string()]
    );
}

/// Mid-statement UNIQUE violation on a late row and duplicate source join key
/// past `max_scan_result_bytes` must roll back atomically leaving 0 mutations.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mid_statement_unique_and_duplicate_key_failure_roll_back_atomically() {
    let server = TestServer::start_with_scan_and_overlay_bytes(128 * 1024, 32 * 1024).await;
    exec(
        &server,
        "CREATE COLLECTION muf_uq_tgt (id TEXT PRIMARY KEY, u INT, tag TEXT, b TEXT)",
    )
    .await;
    exec(
        &server,
        "CREATE UNIQUE INDEX idx_muf_uq_tgt_u ON muf_uq_tgt (u)",
    )
    .await;
    exec(
        &server,
        "CREATE COLLECTION muf_uq_src (id TEXT PRIMARY KEY, new_u INT, b TEXT)",
    )
    .await;

    let count = PAGE_ROWS + 120;
    let pad = "u".repeat(48);
    // Sentinel row holds u = -1, unmentioned by source.
    exec(
        &server,
        &format!("INSERT INTO muf_uq_tgt (id, u, tag, b) VALUES ('sentinel', -1, 'keep', '{pad}')"),
    )
    .await;
    let mut start = 0;
    while start < count {
        let end = (start + 500).min(count);
        let tgt_vals: Vec<String> = (start..end)
            .map(|i| format!("('r{i:05}', {i}, 'orig', '{pad}')"))
            .collect();
        let src_vals: Vec<String> = (start..end)
            .map(|i| {
                // Row on page 2 collides with sentinel (`u = -1`).
                let new_u = if i == PAGE_ROWS + 40 {
                    -1
                } else {
                    (i + 100_000) as isize
                };
                format!("('r{i:05}', {new_u}, '{pad}')")
            })
            .collect();
        exec(
            &server,
            &format!(
                "INSERT INTO muf_uq_tgt (id, u, tag, b) VALUES {}",
                tgt_vals.join(", ")
            ),
        )
        .await;
        exec(
            &server,
            &format!(
                "INSERT INTO muf_uq_src (id, new_u, b) VALUES {}",
                src_vals.join(", ")
            ),
        )
        .await;
        start = end;
    }

    let (code, msg) = simple_error(
        &server,
        "UPDATE muf_uq_tgt SET u = muf_uq_src.new_u, tag = 'mutated' \
         FROM muf_uq_src WHERE muf_uq_tgt.id = muf_uq_src.id",
    )
    .await;
    assert_eq!(code, "23505", "{msg}");
    assert!(
        !has_any_with_tag(&server, "muf_uq_tgt", "tag = 'mutated'").await,
        "page-2 unique failure rolls back all earlier rows"
    );
    assert_eq!(
        server
            .query_text_joined("SELECT id, u, tag FROM muf_uq_tgt WHERE id = 'r00000'")
            .await
            .expect("probe r00000"),
        vec!["r00000\t0\torig".to_owned()]
    );

    // Duplicate source join key past `max_scan_result_bytes` must fail atomically in MERGE.
    exec(
        &server,
        "CREATE COLLECTION muf_dup_src (id TEXT PRIMARY KEY, k TEXT, new_u INT, b TEXT)",
    )
    .await;
    let pad120 = "d".repeat(120);
    let mut start = 0;
    while start < 1_600 {
        let end = (start + 500).min(1_600);
        let vals: Vec<String> = (start..end)
            .map(|i| {
                let k = if i == 1_550 {
                    "r00001".to_owned()
                } else {
                    format!("r{i:05}")
                };
                format!("('s{i:05}', '{k}', 999999, '{pad120}')")
            })
            .collect();
        exec(
            &server,
            &format!(
                "INSERT INTO muf_dup_src (id, k, new_u, b) VALUES {}",
                vals.join(", ")
            ),
        )
        .await;
        start = end;
    }
    let err = server
        .client
        .simple_query(
            "MERGE INTO muf_uq_tgt t USING muf_dup_src s ON t.id = s.k \
             WHEN MATCHED THEN UPDATE SET u = s.new_u, tag = 'dup_mut' \
             WHEN NOT MATCHED THEN INSERT (id, u, tag, b) VALUES (s.k, s.new_u, 'dup_ins', s.b)",
        )
        .await;
    assert!(
        err.is_err(),
        "duplicate source join key across grace partitions must fail"
    );
    assert!(
        !has_any_with_tag(&server, "muf_uq_tgt", "tag = 'dup_mut' OR tag = 'dup_ins'").await,
        "duplicate source join key failure leaves zero target mutations"
    );
}

/// Explicit `BEGIN ... MERGE / UPDATE FROM ... SELECT ... COMMIT / ROLLBACK`
/// reads spilled overlay visibility before commit and honors rollback/commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn explicit_txn_merge_and_update_from_visibility_commit_and_rollback() {
    let server = TestServer::start_with_scan_and_overlay_bytes(128 * 1024, 32 * 1024).await;
    exec(
        &server,
        "CREATE COLLECTION exp_tgt (id TEXT PRIMARY KEY, n INT, tag TEXT, b TEXT)",
    )
    .await;
    exec(
        &server,
        "CREATE COLLECTION exp_src (id TEXT PRIMARY KEY, n INT, tag TEXT, b TEXT)",
    )
    .await;
    seed_kv_like_rows(&server, "exp_tgt", 0..500, 0, 160).await;
    seed_kv_like_rows(&server, "exp_src", 0..1_200, 1_000, 160).await;

    // Explicit transaction: MERGE -> SELECT -> UPDATE FROM -> SELECT -> ROLLBACK.
    exec(&server, "BEGIN").await;
    assert_eq!(
        exec_count(
            &server,
            "MERGE INTO exp_tgt t USING exp_src s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET n = s.n, tag = 'tx_merged' \
             WHEN NOT MATCHED THEN INSERT (id, n, tag, b) VALUES (s.id, s.n, 'tx_ins', s.b)",
        )
        .await,
        1_200
    );
    assert_eq!(
        probe_row(&server, "exp_tgt", "r00000").await,
        vec!["r00000\t1000\ttx_merged".to_owned()],
        "in-txn SELECT must see MERGE updates before COMMIT"
    );
    assert_eq!(
        probe_row(&server, "exp_tgt", "r01199").await,
        vec!["r01199\t2199\ttx_ins".to_owned()],
        "in-txn SELECT must see MERGE inserts before COMMIT"
    );
    assert_eq!(
        exec_count(
            &server,
            "UPDATE exp_tgt SET n = exp_src.n + 5, tag = 'tx_uf' \
             FROM exp_src WHERE exp_tgt.id = exp_src.id",
        )
        .await,
        1_200
    );
    assert_eq!(
        probe_row(&server, "exp_tgt", "r00000").await,
        vec!["r00000\t1005\ttx_uf".to_owned()],
        "in-txn SELECT must see UPDATE ... FROM changes"
    );
    assert_eq!(
        probe_row(&server, "exp_tgt", "r01199").await,
        vec!["r01199\t2204\ttx_uf".to_owned()]
    );
    exec(&server, "ROLLBACK").await;

    assert_eq!(
        probe_row(&server, "exp_tgt", "r00000").await,
        vec!["r00000\t0\torig".to_owned()],
        "ROLLBACK restores pre-BEGIN row"
    );
    assert_eq!(
        probe_row(&server, "exp_tgt", "r01199").await,
        Vec::<String>::new(),
        "ROLLBACK discards inserted rows"
    );

    // Explicit transaction: MERGE + UPDATE FROM + COMMIT.
    exec(&server, "BEGIN").await;
    assert_eq!(
        exec_count(
            &server,
            "MERGE INTO exp_tgt t USING exp_src s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET n = s.n, tag = 'tx_merged' \
             WHEN NOT MATCHED THEN INSERT (id, n, tag, b) VALUES (s.id, s.n, 'tx_ins', s.b)",
        )
        .await,
        1_200
    );
    assert_eq!(
        exec_count(
            &server,
            "UPDATE exp_tgt SET n = exp_src.n + 5, tag = 'tx_committed' \
             FROM exp_src WHERE exp_tgt.id = exp_src.id",
        )
        .await,
        1_200
    );
    exec(&server, "COMMIT").await;

    assert_eq!(
        probe_row(&server, "exp_tgt", "r00000").await,
        vec!["r00000\t1005\ttx_committed".to_owned()]
    );
    assert_eq!(
        probe_row(&server, "exp_tgt", "r01199").await,
        vec!["r01199\t2204\ttx_committed".to_owned()]
    );
}
