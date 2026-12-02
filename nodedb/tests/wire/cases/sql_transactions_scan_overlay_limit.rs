// SPDX-License-Identifier: BUSL-1.1

//! An in-transaction document scan with `LIMIT n` returns `n` rows while more
//! than `n` rows match, however many matching base rows the transaction
//! deleted or moved out of the filter.
//!
//! Each base row resolves against the transaction's staged writes inside the
//! read, before the filter. A staged delete or a filter-failing staged
//! replacement never counts toward `LIMIT`. The base read visits rows in
//! insert order, so the staged writes hide the first rows it reads.

use crate::harness::TestServer;

const ROWS: usize = 1200;
const HIDDEN: usize = 1100;
const BATCH: usize = 200;

async fn seeded(coll: &str, engine: &str) -> TestServer {
    let server = TestServer::start().await;
    server
        .exec(&format!(
            "CREATE COLLECTION {coll} (id STRING NOT NULL PRIMARY KEY, v INT) \
             WITH (engine='{engine}')"
        ))
        .await
        .expect("create collection");
    for start in (0..ROWS).step_by(BATCH) {
        let tuples: Vec<String> = (start..start + BATCH)
            .map(|i| format!("('r{i:05}', {i})"))
            .collect();
        server
            .exec(&format!(
                "INSERT INTO {coll} (id, v) VALUES {}",
                tuples.join(", ")
            ))
            .await
            .expect("insert rows");
    }
    server
}

/// The `v` column of every row `sql` answers, in answer order.
async fn values(server: &TestServer, sql: &str) -> Vec<i64> {
    server
        .query_text(sql)
        .await
        .expect("scan answers")
        .into_iter()
        .map(|s| s.parse().expect("integer value"))
        .collect()
}

/// The `v` column of every row `sql` answers, sorted.
async fn sorted_values(server: &TestServer, sql: &str) -> Vec<i64> {
    let mut v = values(server, sql).await;
    v.sort_unstable();
    v
}

/// Every answered row is distinct and survives the transaction's writes.
fn assert_visible(engine: &str, got: &[i64], want_len: usize) {
    assert_eq!(got.len(), want_len, "{engine}: row count: {got:?}");
    let mut dedup = got.to_vec();
    dedup.dedup();
    assert_eq!(dedup.len(), want_len, "{engine}: distinct rows: {got:?}");
    assert!(
        got.iter().all(|v| (HIDDEN as i64..ROWS as i64).contains(v)),
        "{engine}: only rows the transaction sees: {got:?}"
    );
}

async fn staged_deletes_do_not_count_toward_limit(engine: &str, coll: &str) {
    let server = seeded(coll, engine).await;
    server.exec("BEGIN").await.expect("begin");
    server
        .exec(&format!("DELETE FROM {coll} WHERE v < {HIDDEN}"))
        .await
        .expect("staged delete");

    let got = sorted_values(
        &server,
        &format!("SELECT v FROM {coll} WHERE v >= 0 LIMIT 50"),
    )
    .await;
    assert_visible(engine, &got, 50);

    let got = sorted_values(
        &server,
        &format!("SELECT v FROM {coll} WHERE v >= 0 LIMIT 10 OFFSET 45"),
    )
    .await;
    assert_visible(engine, &got, 10);

    let got = sorted_values(&server, &format!("SELECT v FROM {coll} LIMIT 50")).await;
    assert_visible(engine, &got, 50);

    let got = values(
        &server,
        &format!("SELECT v FROM {coll} WHERE v >= 0 ORDER BY v LIMIT 5"),
    )
    .await;
    assert_eq!(got, vec![1100, 1101, 1102, 1103, 1104], "{engine}: sorted");

    server.exec("ROLLBACK").await.expect("rollback");
    let got = sorted_values(
        &server,
        &format!("SELECT v FROM {coll} WHERE v >= 0 LIMIT 5"),
    )
    .await;
    assert_eq!(got.len(), 5, "{engine}: base after ROLLBACK: {got:?}");
}

async fn filter_failing_replacements_do_not_count_toward_limit(engine: &str, coll: &str) {
    let server = seeded(coll, engine).await;
    server.exec("BEGIN").await.expect("begin");
    server
        .exec(&format!("UPDATE {coll} SET v = -1 WHERE v < {HIDDEN}"))
        .await
        .expect("staged update");

    let got = sorted_values(
        &server,
        &format!("SELECT v FROM {coll} WHERE v >= 0 LIMIT 50"),
    )
    .await;
    assert_visible(engine, &got, 50);

    let got = values(
        &server,
        &format!("SELECT v FROM {coll} WHERE v >= 0 ORDER BY v LIMIT 5"),
    )
    .await;
    assert_eq!(got, vec![1100, 1101, 1102, 1103, 1104], "{engine}: sorted");

    // The replaced rows answer under their staged value.
    let got = values(
        &server,
        &format!("SELECT v FROM {coll} WHERE v < 0 LIMIT 7"),
    )
    .await;
    assert_eq!(got, vec![-1; 7], "{engine}: staged replacements");

    server.exec("ROLLBACK").await.expect("rollback");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schemaless_staged_deletes_do_not_count_toward_limit() {
    staged_deletes_do_not_count_toward_limit("document_schemaless", "lim_sc_del").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_staged_deletes_do_not_count_toward_limit() {
    staged_deletes_do_not_count_toward_limit("document_strict", "lim_st_del").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schemaless_filter_failing_replacements_do_not_count_toward_limit() {
    filter_failing_replacements_do_not_count_toward_limit("document_schemaless", "lim_sc_upd")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_filter_failing_replacements_do_not_count_toward_limit() {
    filter_failing_replacements_do_not_count_toward_limit("document_strict", "lim_st_upd").await;
}
