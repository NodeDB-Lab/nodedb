// SPDX-License-Identifier: BUSL-1.1

//! Wire regression tests for `#785`: numbers and text must not compare equal
//! across strict joins, `USING`, schemaless `%` expressions, filters, or DML,
//! while `Int = Float` and `DateTime = '2026-01-01'` keep working.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn numeric_and_text_do_not_match_across_strict_joins_or_schemaless() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION c785_typed (id TEXT PRIMARY KEY, n BIGINT, ts TIMESTAMP) \
         WITH (engine='document_strict')",
    )
    .await
    .expect("create c785_typed");
    srv.exec(
        "CREATE COLLECTION c785_names (id TEXT PRIMARY KEY, g TEXT) \
         WITH (engine='document_strict')",
    )
    .await
    .expect("create c785_names");
    srv.exec(
        "CREATE COLLECTION c785_loose (id TEXT PRIMARY KEY) WITH (engine='document_schemaless')",
    )
    .await
    .expect("create c785_loose");

    srv.exec(
        "INSERT INTO c785_typed (id, n, ts) VALUES \
         ('t1', 1, '2026-01-01T00:00:00Z'), ('t2', 2, '2026-01-02T00:00:00Z')",
    )
    .await
    .expect("insert c785_typed");
    srv.exec("INSERT INTO c785_names (id, g) VALUES ('n1', '1'), ('n2', '2')")
        .await
        .expect("insert c785_names");
    srv.exec("INSERT INTO c785_loose (id, n, mark) VALUES ('l1', 1, 'init'), ('l2', 2, 'init')")
        .await
        .expect("insert c785_loose");

    // 1. Strict JOIN ON INT = TEXT must refuse with 42883.
    let join_err = srv
        .client
        .query(
            "SELECT t.id, t.n, names.g FROM c785_typed t JOIN c785_names names ON t.n = names.g",
            &[],
        )
        .await
        .expect_err("INT = TEXT join must fail with 42883");
    assert_eq!(
        join_err.as_db_error().map(|e| e.code().code()),
        Some("42883"),
        "expected 42883, got {join_err}"
    );

    // 2. Strict WHERE INT = '1'::text must refuse with 42883.
    let where_err = srv
        .client
        .query("SELECT id FROM c785_typed WHERE n = '1'::text", &[])
        .await
        .expect_err("INT = '1'::text must fail with 42883");
    assert_eq!(
        where_err.as_db_error().map(|e| e.code().code()),
        Some("42883"),
        "expected 42883, got {where_err}"
    );

    // 3. Strict ON t.n % 2 = names.g must refuse with 42883.
    let on_mod_err = srv
        .client
        .query(
            "SELECT t.id FROM c785_typed t JOIN c785_names names ON t.n % 2 = names.g",
            &[],
        )
        .await
        .expect_err("strict INT % 2 = TEXT must fail with 42883");
    assert_eq!(
        on_mod_err.as_db_error().map(|e| e.code().code()),
        Some("42883"),
        "expected 42883, got {on_mod_err}"
    );

    // 4. Schemaless WHERE n = '1'::text returns 0 rows (never matches Int(1)).
    let loose_eq = srv
        .query_rows("SELECT id FROM c785_loose WHERE n = '1'::text")
        .await
        .expect("schemaless n = '1'::text");
    assert!(loose_eq.is_empty(), "expected 0 rows, got {loose_eq:?}");

    // 5. Schemaless n % 2 = '1'::text refuses with 42883 at plan time.
    let loose_mod_err = srv
        .client
        .query("SELECT id FROM c785_loose WHERE n % 2 = '1'::text", &[])
        .await
        .expect_err("schemaless n % 2 = '1'::text must fail with 42883");
    assert_eq!(
        loose_mod_err.as_db_error().map(|e| e.code().code()),
        Some("42883"),
        "expected 42883, got {loose_mod_err}"
    );

    // 6. Schemaless UPDATE WHERE n % 2 = '1'::text refuses with 42883.
    let upd_err = srv
        .client
        .execute(
            "UPDATE c785_loose SET mark = 'hit' WHERE n % 2 = '1'::text",
            &[],
        )
        .await
        .expect_err("schemaless UPDATE n % 2 = '1'::text must fail with 42883");
    assert_eq!(
        upd_err.as_db_error().map(|e| e.code().code()),
        Some("42883"),
        "expected 42883, got {upd_err}"
    );

    // 7. Int = Float still matches.
    let num_eq = srv
        .query_rows("SELECT id FROM c785_typed WHERE n = 1.0")
        .await
        .expect("Int = Float");
    assert_eq!(num_eq, vec![vec!["t1"]]);

    // 8. Timestamp = ISO date string still matches.
    let ts_eq = srv
        .query_rows("SELECT id FROM c785_typed WHERE ts = '2026-01-01T00:00:00Z'")
        .await
        .expect("Timestamp = ISO literal");
    assert_eq!(ts_eq, vec![vec!["t1"]]);
}
