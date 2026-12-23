// SPDX-License-Identifier: BUSL-1.1

//! Materialized sum decimal overflow must return SQLSTATE 22003 cleanly
//! without panicking a Data Plane core or wedging subsequent writes.

use crate::harness::TestServer;

const BIG: &str = "79000000000000000000000000000";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn materialized_sum_overflow_returns_out_of_range_without_halting_writes() {
    let srv = TestServer::start().await;

    srv.exec(
        "CREATE COLLECTION acct_ovf (id TEXT PRIMARY KEY, owner TEXT) \
         WITH (engine='document_strict')",
    )
    .await
    .unwrap();
    srv.exec(
        "CREATE COLLECTION p138 (id TEXT PRIMARY KEY, account_id TEXT, amount DECIMAL) \
         WITH (engine='document_strict')",
    )
    .await
    .unwrap();
    srv.exec(
        "CREATE COLLECTION ovf_unrelated (id TEXT PRIMARY KEY) \
         WITH (engine='document_strict')",
    )
    .await
    .unwrap();
    srv.exec(
        "ALTER COLLECTION acct_ovf ADD COLUMN balance DECIMAL MATERIALIZED_SUM \
         SOURCE p138 ON p138.account_id = acct_ovf.id VALUE p138.amount",
    )
    .await
    .unwrap();

    srv.exec("INSERT INTO acct_ovf (id, owner) VALUES ('acc', 'a'), ('acc2', 'b')")
        .await
        .unwrap();
    srv.exec(
        "INSERT INTO p138 (id, account_id, amount) VALUES ('s1', 'acc2', 2), ('s2', 'acc2', 3)",
    )
    .await
    .unwrap();
    srv.exec(&format!(
        "INSERT INTO p138 (id, account_id, amount) VALUES ('e1', 'acc', {BIG})"
    ))
    .await
    .unwrap();

    srv.expect_error(
        &format!("INSERT INTO p138 (id, account_id, amount) VALUES ('e2', 'acc', {BIG})"),
        "22003",
    )
    .await;

    // The refused statement leaves no source row.
    assert!(
        srv.query_rows("SELECT id FROM p138 WHERE id = 'e2'")
            .await
            .unwrap()
            .is_empty()
    );

    // Inside a block, on an UPDATE, and as the sum of two legs of one statement.
    for sql in [
        format!("INSERT INTO p138 (id, account_id, amount) VALUES ('e3', 'acc', {BIG})"),
        format!("UPDATE p138 SET amount = {BIG}, account_id = 'acc' WHERE id = 's1'"),
        format!(
            "INSERT INTO p138 (id, account_id, amount) \
             VALUES ('e4', 'acc2', {BIG}), ('e5', 'acc2', {BIG})"
        ),
    ] {
        srv.exec("BEGIN").await.unwrap();
        let statement = srv.exec(&sql).await;
        let commit = srv.exec("COMMIT").await;
        let error = statement
            .and(commit)
            .expect_err("the balance is out of range");
        assert!(error.contains("22003"), "{sql}: {error}");
        let _ = srv.exec("ROLLBACK").await;
    }

    // Sibling writes, balance updates on other accounts, and transaction blocks continue working.
    srv.exec("INSERT INTO p138 (id, account_id, amount) VALUES ('s3', 'acc2', 1)")
        .await
        .unwrap();
    srv.exec("BEGIN").await.unwrap();
    srv.exec("INSERT INTO ovf_unrelated (id) VALUES ('u1')")
        .await
        .unwrap();
    srv.exec("COMMIT").await.unwrap();

    assert_eq!(
        srv.query_rows("SELECT balance FROM acct_ovf WHERE id = 'acc'")
            .await
            .unwrap(),
        vec![vec![BIG.to_string()]]
    );
    assert_eq!(
        srv.query_rows("SELECT balance FROM acct_ovf WHERE id = 'acc2'")
            .await
            .unwrap(),
        vec![vec!["6".to_string()]]
    );
}

/// The balance lives on another vShard than the source row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_shard_balance_overflow_is_refused_and_leaves_no_row() {
    let srv = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION acct_far (id TEXT PRIMARY KEY) WITH (engine='document_strict')",
        "CREATE COLLECTION posts_far (id TEXT PRIMARY KEY, account_id TEXT, amount DECIMAL) \
         WITH (engine='document_strict')",
        "ALTER COLLECTION acct_far ADD COLUMN balance DECIMAL MATERIALIZED_SUM \
         SOURCE posts_far ON posts_far.account_id = acct_far.id VALUE posts_far.amount",
        "INSERT INTO acct_far (id) VALUES ('acc')",
    ] {
        srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let post = |id: &str| {
        format!("INSERT INTO posts_far (id, account_id, amount) VALUES ('{id}', 'acc', {BIG})")
    };
    srv.exec(&post("e1")).await.expect("first posting");
    srv.expect_error(&post("e2"), "22003").await;
    srv.exec("INSERT INTO posts_far (id, account_id, amount) VALUES ('e3', 'acc', -1)")
        .await
        .expect("a posting in range");
    assert_eq!(
        srv.query_rows("SELECT id FROM posts_far ORDER BY id")
            .await
            .unwrap(),
        [["e1"], ["e3"]]
    );
}

/// A BALANCED group whose debits pass the DECIMAL range is refused, in one
/// statement and in a block.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_balanced_group_out_of_range_is_refused() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION ledger_ovf WITH BALANCED ON \
         (group_key = journal_id, debit = 'DEBIT', credit = 'CREDIT', amount = amount)",
    )
    .await
    .unwrap();
    let legs = format!(
        "INSERT INTO ledger_ovf (id, journal_id, entry_type, amount) VALUES \
         ('d1', 'j', 'DEBIT', '{BIG}'), ('d2', 'j', 'DEBIT', '{BIG}')"
    );
    srv.expect_error(&legs, "22003").await;
    srv.exec("BEGIN").await.unwrap();
    let statement = srv.exec(&legs).await;
    let commit = srv.exec("COMMIT").await;
    let error = statement
        .and(commit)
        .expect_err("the debits are out of range");
    assert!(error.contains("22003"), "{error}");
    let _ = srv.exec("ROLLBACK").await;
    srv.exec(
        "INSERT INTO ledger_ovf (id, journal_id, entry_type, amount) VALUES \
         ('d3', 'k', 'DEBIT', 5), ('c3', 'k', 'CREDIT', 5)",
    )
    .await
    .expect("a balanced journal after the refusal");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tree_sum_out_of_range_is_refused() {
    let srv = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION tree_ovf".to_string(),
        "INSERT INTO tree_ovf { id: 'root', parent: '', amount: '0' }".to_string(),
        format!("INSERT INTO tree_ovf {{ id: 'c1', parent: 'root', amount: '{BIG}' }}"),
        format!("INSERT INTO tree_ovf {{ id: 'c2', parent: 'root', amount: '{BIG}' }}"),
        "CREATE GRAPH INDEX tree_ovf_ix ON tree_ovf (parent -> id)".to_string(),
    ] {
        srv.exec(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    srv.expect_error(
        "SELECT TREE_SUM(amount, tree_ovf_ix, 'root', 'tree_ovf') FROM tree_ovf LIMIT 1",
        "22003",
    )
    .await;
}
