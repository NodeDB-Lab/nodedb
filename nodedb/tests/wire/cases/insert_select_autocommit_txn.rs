// SPDX-License-Identifier: BUSL-1.1

//! Autocommit `INSERT ... SELECT` runs in an implicit transaction with paged
//! Data-Plane staging into `txn_overlays`:
//!
//! - A PK or UNIQUE conflict on page 2 rolls back page 1 so 0 rows commit.
//! - A large copy past both `max_scan_result_bytes` and
//!   `max_txn_overlay_bytes` streams pages and spills cleanly.
//! - `RETURNING` across pages answers every row in copy order, and breaching
//!   `max_returning_rows` fails fast with `54000` and rolls back all pages.

use crate::harness::TestServer;

const PAGE_ROWS: usize = 4_096;

async fn exec(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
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

async fn seed_numbered_unique(
    server: &TestServer,
    collection: &str,
    count: usize,
    dup_u_at: Option<(usize, usize)>,
) {
    exec(
        server,
        &format!("CREATE COLLECTION {collection} (id TEXT PRIMARY KEY, n INT, u INT)"),
    )
    .await;
    let mut start = 0;
    while start < count {
        let end = (start + 500).min(count);
        let values: Vec<String> = (start..end)
            .map(|i| {
                let u = match dup_u_at {
                    Some((first, second)) if i == second => first,
                    _ => i,
                };
                format!("('r{i:05}', {i}, {u})")
            })
            .collect();
        exec(
            server,
            &format!(
                "INSERT INTO {collection} (id, n, u) VALUES {}",
                values.join(", ")
            ),
        )
        .await;
        start = end;
    }
}

async fn seed_payload_rows(server: &TestServer, collection: &str, count: usize, width: usize) {
    exec(
        server,
        &format!("CREATE COLLECTION {collection} (id TEXT PRIMARY KEY, b TEXT)"),
    )
    .await;
    let payload = "x".repeat(width);
    let mut start = 0;
    while start < count {
        let end = (start + 500).min(count);
        let values: Vec<String> = (start..end)
            .map(|i| format!("('r{i:05}', '{payload}')"))
            .collect();
        exec(
            server,
            &format!(
                "INSERT INTO {collection} (id, b) VALUES {}",
                values.join(", ")
            ),
        )
        .await;
        start = end;
    }
}

/// Multi-page autocommit atomicity: a PK violation on page 2 rolls back page 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn page_two_pk_conflict_rolls_back_page_one() {
    let server = TestServer::start().await;
    let count = PAGE_ROWS + 120;
    seed_numbered_unique(&server, "is_pk_src", count, None).await;
    exec(
        &server,
        "CREATE COLLECTION is_pk_dst (id TEXT PRIMARY KEY, n INT, u INT)",
    )
    .await;
    // Row r04150 lands on page 2 (`4150 >= 4096`).
    exec(
        &server,
        "INSERT INTO is_pk_dst (id, n, u) VALUES ('r04150', -1, -1)",
    )
    .await;

    let (code, message) = simple_error(
        &server,
        "INSERT INTO is_pk_dst (id, n, u) SELECT id, n, u FROM is_pk_src",
    )
    .await;
    assert_eq!(code, "23505", "{message}");
    assert_eq!(
        server
            .query_text_joined("SELECT id, n FROM is_pk_dst")
            .await
            .expect("read dst"),
        vec!["r04150\t-1".to_owned()],
        "page 2 PK failure rolls back all page 1 rows"
    );
}

/// Multi-page autocommit atomicity: a UNIQUE violation on page 2 rolls back
/// page 1 against an initially empty target, leaving 0 rows committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn page_two_unique_conflict_rolls_back_to_zero_rows() {
    let server = TestServer::start().await;
    let count = PAGE_ROWS + 120;
    seed_numbered_unique(&server, "is_uq_src", count, Some((5, PAGE_ROWS + 40))).await;
    exec(
        &server,
        "CREATE COLLECTION is_uq_dst (id TEXT PRIMARY KEY, n INT, u INT)",
    )
    .await;
    exec(
        &server,
        "CREATE UNIQUE INDEX idx_is_uq_dst_u ON is_uq_dst (u)",
    )
    .await;

    let (code, message) = simple_error(
        &server,
        "INSERT INTO is_uq_dst (id, n, u) SELECT id, n, u FROM is_uq_src",
    )
    .await;
    assert_eq!(code, "23505", "{message}");
    assert_eq!(
        count_of(&server, "is_uq_dst").await,
        0,
        "page 2 UNIQUE conflict rolls back page 1 so 0 rows commit"
    );
}

/// A multi-page copy whose total exceeds both `max_scan_result_bytes` and
/// `max_txn_overlay_bytes` streams pages and spills the overlay cleanly.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_copy_past_scan_and_overlay_budgets_commits_and_rolls_back_cleanly() {
    let server = TestServer::start_with_scan_and_overlay_bytes(128 * 1024, 32 * 1024).await;
    let count = 2 * PAGE_ROWS + 400;
    seed_payload_rows(&server, "is_spill_src", count, 48).await;
    exec(
        &server,
        "CREATE COLLECTION is_spill_dst (id TEXT PRIMARY KEY, b TEXT)",
    )
    .await;

    let inserted = server
        .client
        .execute(
            "INSERT INTO is_spill_dst (id, b) SELECT id, b FROM is_spill_src",
            &[],
        )
        .await
        .expect("spilled insert select");
    assert_eq!(
        inserted, count as u64,
        "all pages past scan and overlay budgets commit"
    );
    for probe in [
        "r00000".to_owned(),
        format!("r{PAGE_ROWS:05}"),
        format!("r{:05}", count - 1),
    ] {
        let rows = server
            .query_text(&format!("SELECT id FROM is_spill_dst WHERE id = '{probe}'"))
            .await
            .unwrap_or_else(|e| panic!("probe {probe}: {e}"));
        assert_eq!(rows, vec![probe]);
    }

    // Repeating against a populated page 3 key rolls back all spilled pages.
    exec(
        &server,
        "CREATE COLLECTION is_spill_fail_dst (id TEXT PRIMARY KEY, b TEXT)",
    )
    .await;
    let conflict_id = format!("r{:05}", 2 * PAGE_ROWS + 200);
    exec(
        &server,
        &format!("INSERT INTO is_spill_fail_dst (id, b) VALUES ('{conflict_id}', 'held')"),
    )
    .await;
    let (code, message) = simple_error(
        &server,
        "INSERT INTO is_spill_fail_dst (id, b) SELECT id, b FROM is_spill_src",
    )
    .await;
    assert_eq!(code, "23505", "{message}");
    assert_eq!(
        server
            .query_text_joined("SELECT id, b FROM is_spill_fail_dst")
            .await
            .expect("read fail dst"),
        vec![format!("{conflict_id}\theld")],
        "spilled pages roll back completely on last-page failure"
    );
}

/// Plain (un-ordered) `INSERT ... SELECT ... RETURNING` streams multi-page
/// `DocumentPages` results and rolls back all pages on `max_returning_rows` breach.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multipage_returning_answers_all_rows_and_rolls_back_on_limit_breach() {
    let unlimited = TestServer::start_with_unlimited_returning().await;
    let ok_count = PAGE_ROWS + 300;
    seed_numbered_unique(&unlimited, "is_ret_src", ok_count, None).await;
    exec(
        &unlimited,
        "CREATE COLLECTION is_ret_dst (id TEXT PRIMARY KEY, n INT, u INT)",
    )
    .await;

    let mut returned = unlimited
        .query_rows(
            "INSERT INTO is_ret_dst (id, n, u) SELECT id, n, u FROM is_ret_src RETURNING id, n",
        )
        .await
        .expect("multi-page returning succeeds");
    assert_eq!(returned.len(), ok_count);
    returned.sort();
    for (index, row) in returned.iter().enumerate() {
        assert_eq!(row, &vec![format!("r{index:05}"), index.to_string()]);
    }
    assert_eq!(count_of(&unlimited, "is_ret_dst").await, ok_count);

    // Exceeding `max_returning_rows` on page 2 fails fast with `54000` and commits 0 rows.
    let limit = PAGE_ROWS + 100;
    let bounded = TestServer::start_multicores_with_max_returning_rows(2, limit as u64).await;
    seed_numbered_unique(&bounded, "is_lim_src", 2 * PAGE_ROWS + 50, None).await;
    exec(
        &bounded,
        "CREATE COLLECTION is_lim_dst (id TEXT PRIMARY KEY, n INT, u INT)",
    )
    .await;

    let (code, message) = simple_error(
        &bounded,
        "INSERT INTO is_lim_dst (id, n, u) SELECT id, n, u FROM is_lim_src RETURNING id, n",
    )
    .await;
    assert_eq!(code, "54000", "{message}");
    assert!(
        message.contains(&format!("exceeds limit {limit}")),
        "{message}"
    );
    assert_eq!(
        count_of(&bounded, "is_lim_dst").await,
        0,
        "max_returning_rows breach rolls back page 1"
    );
}
