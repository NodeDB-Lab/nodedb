// SPDX-License-Identifier: BUSL-1.1

//! Fractional numeric literals in generated columns and `TRANSITION CHECK`
//! predicates stay exact `DECIMAL` rather than rounding through `f64`, while
//! exponent literals (`1e2`) remain floating-point.

use crate::harness::TestServer;

const BASE: &str = "123456789012345678.90";
const PLUS_FIVE: &str = "123456789012345678.95";
const WRONG_STEP: &str = "123456789012345679.01";

async fn check_generated_and_transition(server: &TestServer, engine: &str, prefix: &str) {
    let gen_tbl = format!("{prefix}_gen");
    let trn_tbl = format!("{prefix}_trn");
    for sql in [
        format!(
            "CREATE COLLECTION {gen_tbl} (id INT PRIMARY KEY, amount DECIMAL(28,2), \
             plus_five DECIMAL(28,2) GENERATED ALWAYS AS (amount + 0.05) STORED, \
             sci FLOAT GENERATED ALWAYS AS (1e2 + 0.5) STORED) \
             WITH (engine='{engine}')"
        ),
        format!("INSERT INTO {gen_tbl} (id, amount) VALUES (1, {BASE})"),
        format!(
            "CREATE COLLECTION {trn_tbl} (id INT PRIMARY KEY, amount DECIMAL(28,2)) \
             WITH (engine='{engine}')"
        ),
        format!(
            "ALTER COLLECTION {trn_tbl} ADD TRANSITION CHECK step_five \
             (NEW.amount = OLD.amount + 0.05)"
        ),
        format!("INSERT INTO {trn_tbl} (id, amount) VALUES (1, {BASE})"),
        format!("UPDATE {trn_tbl} SET amount = {PLUS_FIVE} WHERE id = 1"),
    ] {
        server
            .exec(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    assert_eq!(
        server
            .query_rows(&format!(
                "SELECT id, amount, plus_five, sci FROM {gen_tbl} ORDER BY id"
            ))
            .await
            .expect("select generated"),
        [["1", BASE, PLUS_FIVE, "100.5"]]
    );

    assert_eq!(
        server
            .query_rows(&format!("SELECT id, amount FROM {trn_tbl} ORDER BY id"))
            .await
            .expect("select transition"),
        [["1", PLUS_FIVE]]
    );

    // Off by 0.01 must be refused by the transition check (not lost to f64 rounding).
    server
        .expect_error(
            &format!("UPDATE {trn_tbl} SET amount = {WRONG_STEP} WHERE id = 1"),
            "23605",
        )
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn generated_and_transition_expressions_keep_exact_decimal_literals() {
    let server = TestServer::start().await;
    check_generated_and_transition(&server, "document_strict", "st").await;
    check_generated_and_transition(&server, "document_schemaless", "sl").await;
}
