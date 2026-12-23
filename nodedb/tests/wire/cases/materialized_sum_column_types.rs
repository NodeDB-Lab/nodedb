// SPDX-License-Identifier: BUSL-1.1

//! The columns `ADD MATERIALIZED_SUM` reads and writes. A strict source holds
//! both the join and the `VALUE` column, and `VALUE` is numeric. A schemaless
//! source is checked on the columns it declares. The total of a strict target
//! is DECIMAL. A refused statement stores nothing.

use crate::harness::TestServer;

async fn run(server: &TestServer, statements: &[&str]) {
    for sql in statements {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
}

fn bind(target: &str, declared: &str, source: &str, join: &str, value: &str) -> String {
    format!(
        "ALTER COLLECTION {target} ADD COLUMN balance {declared} MATERIALIZED_SUM \
         SOURCE {source} ON {source}.{join} = {target}.id VALUE {source}.{value}"
    )
}

async fn create_target(server: &TestServer, target: &str) {
    run(
        server,
        &[
            &format!(
                "CREATE COLLECTION {target} (id TEXT PRIMARY KEY, owner TEXT) \
                 WITH (engine='document_strict')"
            ),
            &format!("INSERT INTO {target} (id, owner) VALUES ('acc', 'alice')"),
        ],
    )
    .await;
}

async fn create_source(server: &TestServer, source: &str, engine: &str) {
    run(
        server,
        &[&format!(
            "CREATE COLLECTION {source} (id TEXT PRIMARY KEY, acct TEXT, amount DECIMAL, \
             qty INT, memo TEXT, flag BOOL) WITH (engine='{engine}')"
        )],
    )
    .await;
}

async fn total(server: &TestServer, target: &str) -> Vec<String> {
    server
        .query_text(&format!("SELECT balance FROM {target} WHERE id = 'acc'"))
        .await
        .unwrap_or_else(|error| panic!("read the total of {target}: {error}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_source_columns_exist_and_value_is_numeric() {
    let server = TestServer::start().await;
    create_target(&server, "ct_st").await;
    create_source(&server, "ct_st_post", "document_strict").await;

    for (join, value, sqlstate) in [
        ("acct", "amuont", "42703"),
        ("acctx", "amount", "42703"),
        ("acct", "memo", "42804"),
        ("acct", "flag", "42804"),
        ("acct", "id", "42804"),
    ] {
        server
            .expect_error(
                &bind("ct_st", "DECIMAL", "ct_st_post", join, value),
                sqlstate,
            )
            .await;
    }
    server
        .expect_error("SELECT balance FROM ct_st", "42703")
        .await;

    run(
        &server,
        &[
            &bind("ct_st", "DECIMAL", "ct_st_post", "acct", "qty"),
            "INSERT INTO ct_st_post (id, acct, qty) VALUES ('p1', 'acc', 7)",
        ],
    )
    .await;
    assert_eq!(total(&server, "ct_st").await, ["7"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schemaless_source_refuses_a_declared_non_numeric_value() {
    let server = TestServer::start().await;
    create_target(&server, "ct_sl").await;
    create_source(&server, "ct_sl_post", "document_schemaless").await;

    for value in ["memo", "flag"] {
        server
            .expect_error(
                &bind("ct_sl", "DECIMAL", "ct_sl_post", "acct", value),
                "42804",
            )
            .await;
    }

    // `extra` is not a declared column: a schemaless row can carry it.
    run(
        &server,
        &[
            &bind("ct_sl", "DECIMAL", "ct_sl_post", "acct", "extra"),
            "INSERT INTO ct_sl_post (id, acct, extra) VALUES ('p1', 'acc', 5)",
        ],
    )
    .await;
    assert_eq!(total(&server, "ct_sl").await, ["5"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_target_total_is_decimal() {
    let server = TestServer::start().await;
    create_target(&server, "ct_ty").await;
    create_source(&server, "ct_ty_post", "document_strict").await;

    for declared in ["BOOL", "TEXT", "INT", "BIGINT", "FLOAT"] {
        server
            .expect_error(
                &bind("ct_ty", declared, "ct_ty_post", "acct", "amount"),
                "42804",
            )
            .await;
    }
    server
        .expect_error("SELECT balance FROM ct_ty", "42703")
        .await;

    run(
        &server,
        &[
            &bind("ct_ty", "DECIMAL(18,2)", "ct_ty_post", "acct", "amount"),
            "INSERT INTO ct_ty_post (id, acct, amount) VALUES ('p1', 'acc', 7.5)",
        ],
    )
    .await;
    let stored: f64 = total(&server, "ct_ty").await[0]
        .parse()
        .expect("a numeric total");
    assert!((stored - 7.5).abs() < 1e-9, "got {stored}");
}
