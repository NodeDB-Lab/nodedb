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

async fn check_decimal_rounding_matches_sum(server: &TestServer, engine: &str, prefix: &str) {
    let target = format!("{prefix}_la");
    let source = format!("{prefix}_lt");
    let staging = format!("{prefix}_st");
    run(
        server,
        &[
            &format!(
                "CREATE COLLECTION {target} (id TEXT PRIMARY KEY, owner TEXT) \
                 WITH (engine='{engine}')"
            ),
            &format!("INSERT INTO {target} (id, owner) VALUES ('a1', 'x')"),
            &format!(
                "CREATE COLLECTION {source} (id TEXT PRIMARY KEY, acct TEXT, \
                 amount DECIMAL(12,2)) WITH (engine='{engine}')"
            ),
            &format!(
                "ALTER COLLECTION {target} ADD COLUMN balance DECIMAL(12,2) \
                 MATERIALIZED_SUM SOURCE {source} ON {source}.acct = {target}.id \
                 VALUE {source}.amount"
            ),
            &format!(
                "INSERT INTO {source} (id, acct, amount) VALUES \
                 ('p1', 'a1', 11.05), ('p2', 'a1', 11.05), ('p3', 'a1', 11.05)"
            ),
            // Predicate update: 11.05 * 1.10 = 12.1550 rounds to 12.16 per row (sum 36.48).
            &format!("UPDATE {source} SET amount = amount * 1.10"),
        ],
    )
    .await;

    let rows = server
        .query_rows(&format!(
            "SELECT balance, (SELECT sum(amount) FROM {source}) AS real FROM {target}"
        ))
        .await
        .expect("balance after predicate update");
    assert_eq!(rows, vec![vec!["36.48", "36.48"]]);

    // Insert rounding: 0.005 rounds to 0.01 (sum 36.49).
    run(
        server,
        &[&format!(
            "INSERT INTO {source} (id, acct, amount) VALUES ('p4', 'a1', 0.005)"
        )],
    )
    .await;
    let after_insert = server
        .query_rows(&format!(
            "SELECT balance, (SELECT sum(amount) FROM {source}) AS real FROM {target}"
        ))
        .await
        .expect("balance after rounding insert");
    assert_eq!(after_insert, vec![vec!["36.49", "36.49"]]);

    // Point update rounding: 12.16 * 1.10 = 13.3760 rounds to 13.38 (+1.22 -> 37.71).
    run(
        server,
        &[&format!(
            "UPDATE {source} SET amount = amount * 1.10 WHERE id = 'p1'"
        )],
    )
    .await;
    let after_point = server
        .query_rows(&format!(
            "SELECT balance, (SELECT sum(amount) FROM {source}) AS real FROM {target}"
        ))
        .await
        .expect("balance after point update");
    assert_eq!(after_point, vec![vec!["37.71", "37.71"]]);

    // ON CONFLICT DO UPDATE rounding: 12.16 * 1.10 = 13.3760 -> 13.38 (+1.22 -> 38.93).
    run(
        server,
        &[&format!(
            "INSERT INTO {source} (id, acct, amount) VALUES ('p2', 'a1', 0.00) \
             ON CONFLICT (id) DO UPDATE SET amount = amount * 1.10"
        )],
    )
    .await;
    let after_upsert = server
        .query_rows(&format!(
            "SELECT balance, (SELECT sum(amount) FROM {source}) AS real FROM {target}"
        ))
        .await
        .expect("balance after upsert rounding");
    assert_eq!(after_upsert, vec![vec!["38.93", "38.93"]]);

    // MERGE rounding: 12.16 * 1.10 = 13.3760 -> 13.38 (+1.22 -> 40.15).
    run(
        server,
        &[
            &format!("CREATE COLLECTION {staging} (id TEXT PRIMARY KEY) WITH (engine='{engine}')"),
            &format!("INSERT INTO {staging} (id) VALUES ('p3')"),
            &format!(
                "MERGE INTO {source} AS dst USING {staging} AS src ON dst.id = src.id \
                 WHEN MATCHED THEN UPDATE SET amount = dst.amount * 1.10"
            ),
        ],
    )
    .await;
    let after_merge = server
        .query_rows(&format!(
            "SELECT balance, (SELECT sum(amount) FROM {source}) AS real FROM {target}"
        ))
        .await
        .expect("balance after merge rounding");
    assert_eq!(after_merge, vec![vec!["40.15", "40.15"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn decimal_rounding_matches_sum_strict() {
    let server = TestServer::start().await;
    check_decimal_rounding_matches_sum(&server, "document_strict", "ms_rnd_st").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn decimal_rounding_matches_sum_schemaless() {
    let server = TestServer::start().await;
    check_decimal_rounding_matches_sum(&server, "document_schemaless", "ms_rnd_sl").await;
}
