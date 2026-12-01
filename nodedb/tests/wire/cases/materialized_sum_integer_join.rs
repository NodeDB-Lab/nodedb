// SPDX-License-Identifier: BUSL-1.1

//! Materialized sum over an integer join column must maintain the target
//! balance across inserts, updates, deletes, and `VERIFY_BALANCE`.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn materialized_sum_maintains_integer_join_column() {
    let srv = TestServer::start().await;

    srv.exec(
        "CREATE COLLECTION accounts_i (id INT PRIMARY KEY, owner TEXT) \
         WITH (engine='document_strict')",
    )
    .await
    .unwrap();
    srv.exec(
        "CREATE COLLECTION postings_i (id TEXT PRIMARY KEY, account_id INT, amount DECIMAL) \
         WITH (engine='document_strict')",
    )
    .await
    .unwrap();
    srv.exec(
        "ALTER COLLECTION accounts_i ADD COLUMN balance DECIMAL MATERIALIZED_SUM \
         SOURCE postings_i ON postings_i.account_id = accounts_i.id VALUE postings_i.amount",
    )
    .await
    .unwrap();

    srv.exec("INSERT INTO accounts_i (id, owner) VALUES (1, 'x'), (2, 'y')")
        .await
        .unwrap();
    srv.exec(
        "INSERT INTO postings_i (id, account_id, amount) VALUES \
         ('e0', 1, 10), ('e1', 1, 5), ('e2', 2, 7)",
    )
    .await
    .unwrap();

    let rows = srv
        .query_rows("SELECT id, balance FROM accounts_i ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![
            vec!["1".to_string(), "15".to_string()],
            vec!["2".to_string(), "7".to_string()],
        ]
    );

    srv.exec("UPDATE postings_i SET account_id = 2 WHERE id = 'e1'")
        .await
        .unwrap();
    srv.exec("DELETE FROM postings_i WHERE id = 'e0'")
        .await
        .unwrap();

    let rows = srv
        .query_rows("SELECT id, balance FROM accounts_i ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![
            vec!["1".to_string(), "0".to_string()],
            vec!["2".to_string(), "12".to_string()],
        ]
    );

    let verify = srv
        .query_text("SELECT VERIFY_BALANCE('accounts_i', 'balance')")
        .await
        .unwrap();
    assert_eq!(verify.len(), 1);
    let parsed: serde_json::Value = serde_json::from_str(&verify[0]).unwrap();
    assert_eq!(parsed["rows_checked"], 2);
    assert_eq!(parsed["discrepancies"], 0);
    assert_eq!(parsed["valid"], true);
}
