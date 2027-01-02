// SPDX-License-Identifier: BUSL-1.1

//! KV sorted indexes encode stored `DECIMAL`, `TIMESTAMP`, and `DURATION`
//! columns from typed `nodedb_types::Value` rows rather than JSON strings, so
//! `TOPK`, `RANK`, `SCORE`, and numeric `RANGE` bounds sort and match by value
//! order instead of lexicographical text order.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_sorted_index_orders_decimal_and_matches_numeric_range() {
    let srv = TestServer::start().await;

    for sql in [
        "CREATE COLLECTION kv_si_dec_t \
         (id TEXT PRIMARY KEY, score DECIMAL(12,2), ts TIMESTAMP, dur DURATION) \
         WITH (engine='kv')",
        "CREATE SORTED INDEX kv_si_dec_asc ON kv_si_dec_t (score ASC) KEY id",
        "CREATE SORTED INDEX kv_si_dec_desc ON kv_si_dec_t (score DESC) KEY id",
        "CREATE SORTED INDEX kv_si_dur_asc ON kv_si_dec_t (dur ASC) KEY id",
        "INSERT INTO kv_si_dec_t (id, score, ts, dur) VALUES \
         ('k9', 9.00, TIMESTAMP '2024-01-02 00:00:00', INTERVAL '2 hours'), \
         ('k10', 10.00, TIMESTAMP '2024-01-01 00:00:00', INTERVAL '10 hours'), \
         ('k100', 100.00, TIMESTAMP '2024-01-03 00:00:00', INTERVAL '1 day')",
    ] {
        srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    let topk_asc = srv
        .query_rows("SELECT * FROM TOPK(kv_si_dec_asc, 5)")
        .await
        .expect("topk asc");
    let ids_asc: Vec<&str> = topk_asc.iter().map(|r| r[1].as_str()).collect();
    assert_eq!(ids_asc, ["k9", "k10", "k100"]);

    let topk_desc = srv
        .query_rows("SELECT * FROM TOPK(kv_si_dec_desc, 5)")
        .await
        .expect("topk desc");
    let ids_desc: Vec<&str> = topk_desc.iter().map(|r| r[1].as_str()).collect();
    assert_eq!(ids_desc, ["k100", "k10", "k9"]);

    let range_rows = srv
        .query_rows("SELECT * FROM RANGE(kv_si_dec_asc, 8, 20)")
        .await
        .expect("numeric range on decimal sorted index");
    let range_ids: Vec<&str> = range_rows.iter().map(|r| r[1].as_str()).collect();
    assert_eq!(range_ids, ["k9", "k10"]);

    // Duration sorted index orders chronologically (2h < 10h < 1d).
    let dur_rows = srv
        .query_rows("SELECT * FROM TOPK(kv_si_dur_asc, 5)")
        .await
        .expect("duration topk");
    let dur_ids: Vec<&str> = dur_rows.iter().map(|r| r[1].as_str()).collect();
    assert_eq!(dur_ids, ["k9", "k10", "k100"]);

    // Backfill path: a sorted index created after rows already exist must rank identically.
    srv.exec("CREATE SORTED INDEX kv_si_dec_backfill ON kv_si_dec_t (score ASC) KEY id")
        .await
        .expect("backfill sorted index");
    let backfill_rows = srv
        .query_rows("SELECT * FROM TOPK(kv_si_dec_backfill, 5)")
        .await
        .expect("backfill topk");
    let backfill_ids: Vec<&str> = backfill_rows.iter().map(|r| r[1].as_str()).collect();
    assert_eq!(backfill_ids, ["k9", "k10", "k100"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_sorted_index_orders_fractional_decimals_past_two_pow_53() {
    let srv = TestServer::start().await;

    for sql in [
        "CREATE COLLECTION kv_si_dec_hi (id TEXT PRIMARY KEY, score DECIMAL(22,2)) WITH (engine='kv')",
        "CREATE SORTED INDEX kv_si_dec_hi_asc ON kv_si_dec_hi (score ASC) KEY id",
        "CREATE SORTED INDEX kv_si_dec_hi_desc ON kv_si_dec_hi (score DESC) KEY id",
        "INSERT INTO kv_si_dec_hi (id, score) VALUES \
         ('hi', 9007199254740993.90), \
         ('lo', 9007199254740993.20), \
         ('neg_lo', -9007199254740993.90), \
         ('neg_hi', -9007199254740993.20)",
    ] {
        srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    let asc = srv
        .query_rows("SELECT * FROM TOPK(kv_si_dec_hi_asc, 10)")
        .await
        .expect("topk asc");
    let asc_ids: Vec<&str> = asc.iter().map(|r| r[1].as_str()).collect();
    assert_eq!(asc_ids, ["neg_lo", "neg_hi", "lo", "hi"]);

    let desc = srv
        .query_rows("SELECT * FROM TOPK(kv_si_dec_hi_desc, 10)")
        .await
        .expect("topk desc");
    let desc_ids: Vec<&str> = desc.iter().map(|r| r[1].as_str()).collect();
    assert_eq!(desc_ids, ["hi", "lo", "neg_hi", "neg_lo"]);

    let range_hi = srv
        .query_rows("SELECT * FROM RANGE(kv_si_dec_hi_asc, 9007199254740993.5, 9007199254740994.0)")
        .await
        .expect("range above midpoint");
    let range_hi_ids: Vec<&str> = range_hi.iter().map(|r| r[1].as_str()).collect();
    assert_eq!(range_hi_ids, ["hi"]);

    let range_lo = srv
        .query_rows(
            "SELECT * FROM RANGE(kv_si_dec_hi_desc, 9007199254740993.0, 9007199254740993.5)",
        )
        .await
        .expect("range below midpoint desc");
    let range_lo_ids: Vec<&str> = range_lo.iter().map(|r| r[1].as_str()).collect();
    assert_eq!(range_lo_ids, ["lo"]);
}
