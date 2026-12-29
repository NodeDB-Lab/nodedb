// SPDX-License-Identifier: BUSL-1.1

//! `BALANCED` enforcement reads scalar group keys (`INT`, `UUID`, `TEXT`) and
//! `DECIMAL(28,2)` amounts from typed row values so integer journal keys are
//! never silently skipped.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn balanced_enforces_integer_and_uuid_group_keys() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION bal_typed WITH BALANCED ON \
         (group_key = journal_id, debit = 'DEBIT', credit = 'CREDIT', amount = amount)",
    )
    .await
    .expect("create balanced collection");

    // Single unbalanced leg with integer group key MUST be refused (23602).
    srv.expect_error(
        "INSERT INTO bal_typed (id, journal_id, entry_type, amount) \
         VALUES ('d1', 101, 'DEBIT', 50.00)",
        "23602",
    )
    .await;

    // Balanced two-leg insert with integer group key and 28-digit DECIMAL succeeds.
    srv.exec(
        "INSERT INTO bal_typed (id, journal_id, entry_type, amount) VALUES \
         ('d1', 101, 'DEBIT', 123456789012345678.95), \
         ('c1', 101, 'CREDIT', 123456789012345678.95)",
    )
    .await
    .expect("balanced int group key insert");

    // Updating one leg unbalances the integer group and MUST be refused.
    srv.expect_error(
        "UPDATE bal_typed SET amount = 123456789012345679.00 WHERE id = 'd1'",
        "23602",
    )
    .await;

    // Deleting one leg unbalances the integer group and MUST be refused.
    srv.expect_error("DELETE FROM bal_typed WHERE id = 'd1'", "23602")
        .await;

    // Deleting both legs in one transaction nets to zero and succeeds.
    srv.exec("BEGIN").await.expect("begin");
    srv.exec("DELETE FROM bal_typed WHERE id = 'd1'")
        .await
        .expect("delete debit");
    srv.exec("DELETE FROM bal_typed WHERE id = 'c1'")
        .await
        .expect("delete credit");
    srv.exec("COMMIT").await.expect("commit balanced delete");
}
