// SPDX-License-Identifier: BUSL-1.1

//! A materialized-sum balance write on a schemaless target preserves the
//! Decimal type of the balance column and the stored types of every untouched
//! column (such as TIMESTAMP and DECIMAL) on both autocommit and explicit
//! transaction paths.

use crate::harness::TestServer;

async fn run(server: &TestServer, statements: &[&str]) {
    for sql in statements {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schemaless_target_keeps_balance_and_untouched_column_types() {
    let server = TestServer::start().await;
    run(
        &server,
        &[
            "CREATE COLLECTION mst_sl (id TEXT PRIMARY KEY, credit_limit DECIMAL(28,2), \
             created_at TIMESTAMP) WITH (engine='document_schemaless')",
            "INSERT INTO mst_sl (id, credit_limit, created_at) VALUES \
             ('acc', 123456789012345678.95, TIMESTAMP '2024-01-01 02:00:00')",
            "CREATE COLLECTION mss_sl (id TEXT PRIMARY KEY, acct TEXT, amount DECIMAL(28,2)) \
             WITH (engine='document_schemaless')",
            "ALTER COLLECTION mst_sl ADD COLUMN balance DECIMAL(28,2) MATERIALIZED_SUM \
             SOURCE mss_sl ON mss_sl.acct = mst_sl.id VALUE mss_sl.amount",
        ],
    )
    .await;

    // Autocommit balance writeback.
    run(
        &server,
        &["INSERT INTO mss_sl (id, acct, amount) VALUES ('p1', 'acc', 10.50)"],
    )
    .await;
    let balance_add = server
        .query_text("SELECT balance + 0.50 FROM mst_sl WHERE id = 'acc'")
        .await
        .expect("balance arithmetic after autocommit");
    assert_eq!(balance_add, ["11.00"]);
    let ts_add = server
        .query_text("SELECT created_at + INTERVAL '2 hours' FROM mst_sl WHERE id = 'acc'")
        .await
        .expect("timestamp arithmetic after autocommit");
    assert_eq!(ts_add, ["2024-01-01 04:00:00"]);
    let limit_add = server
        .query_text("SELECT credit_limit + 0.05 FROM mst_sl WHERE id = 'acc'")
        .await
        .expect("decimal arithmetic after autocommit");
    assert_eq!(limit_add, ["123456789012345679.00"]);

    // Explicit transaction (staged ApplyBalanceDelta) balance writeback.
    run(
        &server,
        &[
            "BEGIN",
            "INSERT INTO mss_sl (id, acct, amount) VALUES ('p2', 'acc', 2.25)",
            "COMMIT",
        ],
    )
    .await;
    let balance_after_txn = server
        .query_text("SELECT balance + 0.25 FROM mst_sl WHERE id = 'acc'")
        .await
        .expect("balance arithmetic after txn");
    assert_eq!(balance_after_txn, ["13.00"]);
    let ts_after_txn = server
        .query_text("SELECT created_at + INTERVAL '2 hours' FROM mst_sl WHERE id = 'acc'")
        .await
        .expect("timestamp arithmetic after txn");
    assert_eq!(ts_after_txn, ["2024-01-01 04:00:00"]);
}
