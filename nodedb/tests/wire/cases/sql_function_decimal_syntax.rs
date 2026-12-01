// SPDX-License-Identifier: BUSL-1.1

//! `CREATE FUNCTION` accepts `DECIMAL` / `NUMERIC` parameter types,
//! `LANGUAGE SQL`, and `BEGIN ... END` / `$$ ... $$` body forms.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_function_accepts_decimal_language_sql_and_dollar_bodies() {
    let server = TestServer::start().await;

    server
        .exec(
            "CREATE OR REPLACE FUNCTION tier_label(amount DECIMAL) \
             RETURNS VARCHAR LANGUAGE SQL STABLE \
             BEGIN \
               IF amount > 1000 THEN RETURN 'premium'; \
               ELSIF amount > 100 THEN RETURN 'standard'; \
               ELSE RETURN 'basic'; \
               END IF; \
             END",
        )
        .await
        .expect("CREATE FUNCTION with DECIMAL + LANGUAGE SQL + procedural BEGIN must succeed");

    server
        .exec(
            "CREATE OR REPLACE FUNCTION scaled_fee(amount NUMERIC(10, 2)) \
             RETURNS DECIMAL LANGUAGE SQL IMMUTABLE \
             AS $$ amount * 0.05 $$",
        )
        .await
        .expect("CREATE FUNCTION with NUMERIC(10, 2) + $$ body must succeed");

    let rows = server.query_named_rows("SHOW FUNCTIONS").await.unwrap();
    for name in ["tier_label", "scaled_fee"] {
        assert!(
            rows.iter()
                .any(|r| r.get("name").map(String::as_str) == Some(name)),
            "SHOW FUNCTIONS must list {name}: {rows:?}"
        );
    }

    server.exec("DROP FUNCTION tier_label").await.unwrap();
    server.exec("DROP FUNCTION scaled_fee").await.unwrap();
}
