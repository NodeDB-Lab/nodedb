// SPDX-License-Identifier: BUSL-1.1

//! Materialized-sum updates and upserts whose SET expressions read a stored
//! DECIMAL column keep exact precision on both point and predicate writes.

use crate::harness::TestServer;

async fn run(server: &TestServer, statements: &[&str]) {
    for sql in statements {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
}

async fn check_decimal_updates(server: &TestServer, engine: &str, prefix: &str) {
    let target = format!("{prefix}_mt");
    let source = format!("{prefix}_ms");
    run(
        server,
        &[
            &format!(
                "CREATE COLLECTION {target} (id TEXT PRIMARY KEY, owner TEXT) \
                 WITH (engine='{engine}')"
            ),
            &format!("INSERT INTO {target} (id, owner) VALUES ('acc', 'alice')"),
            &format!(
                "CREATE COLLECTION {source} (id TEXT PRIMARY KEY, acct TEXT, \
                 amount DECIMAL(28,2), ts TIMESTAMP) WITH (engine='{engine}')"
            ),
            &format!(
                "ALTER COLLECTION {target} ADD COLUMN balance DECIMAL(28,2) \
                 MATERIALIZED_SUM SOURCE {source} ON {source}.acct = {target}.id \
                 VALUE {source}.amount"
            ),
            &format!(
                "INSERT INTO {source} (id, acct, amount, ts) VALUES \
                 ('p1', 'acc', 123456789012345678.95, TIMESTAMP '2024-01-01 02:00:00')"
            ),
            &format!(
                "INSERT INTO {source} (id, acct, amount, ts) VALUES \
                 ('p2', 'acc', 123456789012345678.96, TIMESTAMP '2024-01-01 10:00:00')"
            ),
        ],
    )
    .await;

    let initial = server
        .query_text(&format!("SELECT balance FROM {target} WHERE id = 'acc'"))
        .await
        .expect("initial balance");
    assert_eq!(initial, ["246913578024691357.91"]);

    // Point update with a decimal literal RHS.
    run(
        server,
        &[&format!(
            "UPDATE {source} SET amount = amount + 0.05 WHERE id = 'p1'"
        )],
    )
    .await;
    let after_point = server
        .query_text(&format!("SELECT balance FROM {target} WHERE id = 'acc'"))
        .await
        .expect("after point update");
    assert_eq!(after_point, ["246913578024691357.96"]);

    // Bulk (predicate) update with a decimal literal RHS.
    run(
        server,
        &[&format!(
            "UPDATE {source} SET amount = amount + 0.05 \
             WHERE ts < TIMESTAMP '2024-01-01 05:00:00'"
        )],
    )
    .await;
    let after_bulk = server
        .query_text(&format!("SELECT balance FROM {target} WHERE id = 'acc'"))
        .await
        .expect("after bulk update");
    assert_eq!(after_bulk, ["246913578024691358.01"]);

    // ON CONFLICT DO UPDATE with a decimal literal RHS.
    run(
        server,
        &[&format!(
            "INSERT INTO {source} (id, acct, amount, ts) \
             VALUES ('p1', 'acc', 99.00, TIMESTAMP '2024-01-01 02:00:00') \
             ON CONFLICT (id) DO UPDATE SET amount = amount + 0.50"
        )],
    )
    .await;
    let after_upsert = server
        .query_text(&format!("SELECT balance FROM {target} WHERE id = 'acc'"))
        .await
        .expect("after upsert");
    assert_eq!(after_upsert, ["246913578024691358.51"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn decimal_update_keeps_materialized_sum_balance_strict() {
    let server = TestServer::start().await;
    check_decimal_updates(&server, "document_strict", "ms_dec_st").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn decimal_update_keeps_materialized_sum_balance_schemaless() {
    let server = TestServer::start().await;
    check_decimal_updates(&server, "document_schemaless", "ms_dec_sl").await;
}
