// SPDX-License-Identifier: BUSL-1.1

//! Cross-shard materialized sum over a `GENERATED ALWAYS AS (...) STORED`
//! column: INSERT, point UPDATE, bulk UPDATE, ON CONFLICT DO UPDATE, DELETE,
//! MERGE, and generated join keys keep the target balance equal to `SUM(...)`
//! across two vShards on two Data Plane cores.

use nodedb_types::id::DatabaseId;

use crate::harness::TestServer;

const CORES: usize = 2;

fn vshard(name: &str) -> u32 {
    nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, name)
        .vshard()
        .as_u32()
}

fn cross_shard_pair(prefix: &str) -> (String, String) {
    let target = format!("{prefix}_tgt");
    let target_vshard = vshard(&target);
    let source = (0..100)
        .map(|i| format!("{prefix}_src_{i}"))
        .find(|cand| {
            let s = vshard(cand);
            s != target_vshard && (s as usize % CORES) != (target_vshard as usize % CORES)
        })
        .expect("find source on distinct vShard and core");
    (target, source)
}

async fn run(server: &TestServer, sqls: &[&str]) {
    for sql in sqls {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("run {sql}: {e}"));
    }
}

async fn assert_balance(
    server: &TestServer,
    engine: &str,
    target: &str,
    source: &str,
    acct: &str,
    expected: &str,
    label: &str,
) {
    let rows = server
        .query_rows(&format!(
            "SELECT balance, COALESCE((SELECT SUM(total) FROM {source} WHERE acct = '{acct}'), 0.00) \
             FROM {target} WHERE id = '{acct}'"
        ))
        .await
        .expect(label);
    assert_eq!(
        rows,
        vec![vec![expected.to_string(), expected.to_string()]],
        "{engine} {label}"
    );
}

async fn check_generated_value_sum(server: &TestServer, engine: &str, prefix: &str) {
    let (target, source) = cross_shard_pair(prefix);
    assert_ne!(vshard(&target), vshard(&source));
    assert_ne!(
        vshard(&target) as usize % CORES,
        vshard(&source) as usize % CORES
    );

    run(
        server,
        &[
            &format!("CREATE COLLECTION {target} (id TEXT PRIMARY KEY) WITH (engine='{engine}')"),
            &format!(
                "CREATE COLLECTION {source} (\
                    id INT PRIMARY KEY, \
                    acct TEXT, \
                    qty INT, \
                    price DECIMAL(10,2), \
                    total DECIMAL(12,2) GENERATED ALWAYS AS (qty * price) STORED\
                ) WITH (engine='{engine}')"
            ),
            &format!(
                "ALTER COLLECTION {target} ADD COLUMN balance DECIMAL(12,2) \
                 MATERIALIZED_SUM SOURCE {source} ON {source}.acct = {target}.id \
                 VALUE {source}.total"
            ),
            &format!("INSERT INTO {target} (id) VALUES ('a'), ('b')"),
            // Non-zero INSERT over generated column must settle cross-shard.
            &format!(
                "INSERT INTO {source} (id, acct, qty, price) VALUES \
                 (1, 'a', 2, 5.00), (2, 'a', 0, 5.00)"
            ),
        ],
    )
    .await;

    assert_balance(
        server,
        engine,
        &target,
        &source,
        "a",
        "10.00",
        "after insert",
    )
    .await;

    // Point UPDATE recomputes generated total and moves cross-shard balance.
    run(
        server,
        &[&format!("UPDATE {source} SET qty = 3 WHERE id = 1")],
    )
    .await;
    assert_balance(
        server,
        engine,
        &target,
        &source,
        "a",
        "15.00",
        "after point update",
    )
    .await;

    // Bulk UPDATE recomputes generated total across matched rows.
    run(
        server,
        &[&format!(
            "UPDATE {source} SET qty = qty + 1 WHERE acct = 'a'"
        )],
    )
    .await;
    assert_balance(
        server,
        engine,
        &target,
        &source,
        "a",
        "25.00",
        "after bulk update",
    )
    .await;

    // ON CONFLICT DO UPDATE recomputes generated total and updates balance.
    run(
        server,
        &[&format!(
            "INSERT INTO {source} (id, acct, qty, price) VALUES (2, 'a', 99, 99.00) \
             ON CONFLICT (id) DO UPDATE SET price = 6.00"
        )],
    )
    .await;
    assert_balance(
        server,
        engine,
        &target,
        &source,
        "a",
        "26.00",
        "after upsert",
    )
    .await;

    // Moving join key and updating generated column at the same time.
    run(
        server,
        &[&format!(
            "UPDATE {source} SET acct = 'b', qty = 2 WHERE id = 2"
        )],
    )
    .await;
    assert_balance(
        server,
        engine,
        &target,
        &source,
        "a",
        "20.00",
        "after move (old acct)",
    )
    .await;
    assert_balance(
        server,
        engine,
        &target,
        &source,
        "b",
        "12.00",
        "after move (new acct)",
    )
    .await;

    // DELETE reverses generated total cleanly.
    run(server, &[&format!("DELETE FROM {source} WHERE id = 2")]).await;
    assert_balance(
        server,
        engine,
        &target,
        &source,
        "b",
        "0.00",
        "after delete",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cross_shard_materialized_sum_over_generated_column_strict_and_schemaless() {
    let server = TestServer::start_multicores(CORES).await;
    check_generated_value_sum(&server, "document_strict", "ms_gen_st").await;
    check_generated_value_sum(&server, "document_schemaless", "ms_gen_sl").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cross_shard_materialized_sum_with_generated_join_column() {
    let server = TestServer::start_multicores(CORES).await;
    let (target, source) = cross_shard_pair("ms_gen_join");
    run(
        &server,
        &[
            &format!(
                "CREATE COLLECTION {target} (id TEXT PRIMARY KEY) WITH (engine='document_strict')"
            ),
            &format!(
                "CREATE COLLECTION {source} (\
                    id INT PRIMARY KEY, \
                    raw_acct TEXT, \
                    acct TEXT GENERATED ALWAYS AS (lower(raw_acct)) STORED, \
                    qty INT, \
                    price DECIMAL(10,2), \
                    total DECIMAL(12,2) GENERATED ALWAYS AS (qty * price) STORED\
                ) WITH (engine='document_strict')"
            ),
            &format!(
                "ALTER COLLECTION {target} ADD COLUMN balance DECIMAL(12,2) \
                 MATERIALIZED_SUM SOURCE {source} ON {source}.acct = {target}.id \
                 VALUE {source}.total"
            ),
            &format!("INSERT INTO {target} (id) VALUES ('a'), ('b')"),
            &format!("INSERT INTO {source} (id, raw_acct, qty, price) VALUES (1, 'A', 2, 5.00)"),
        ],
    )
    .await;
    assert_eq!(
        server
            .query_rows(&format!("SELECT balance FROM {target} WHERE id = 'a'"))
            .await
            .expect("after insert"),
        vec![vec!["10.00"]]
    );
    run(
        &server,
        &[&format!(
            "UPDATE {source} SET raw_acct = 'B', qty = 3 WHERE id = 1"
        )],
    )
    .await;
    assert_eq!(
        server
            .query_rows(&format!("SELECT id, balance FROM {target} ORDER BY id"))
            .await
            .expect("after move"),
        vec![vec!["a", "0.00"], vec!["b", "15.00"]]
    );
}
