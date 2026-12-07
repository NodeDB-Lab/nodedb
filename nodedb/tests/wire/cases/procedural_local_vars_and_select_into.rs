// SPDX-License-Identifier: BUSL-1.1

//! End-to-end pgwire tests for procedural local variables (`DECLARE`, `:=`,
//! `FOR` shadowing) and AST-driven `SELECT ... INTO [STRICT]`, across both
//! simple and extended query protocols.

use tokio_postgres::types::Type;

use crate::harness::TestServer;

/// `DECLARE`, `:=`, and `SELECT ... INTO` preserve exact query projection order
/// even when output columns are ordered descending alphabetically (`z, a`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn declare_assign_and_select_into_projection_order() {
    let server = TestServer::start().await;

    server
        .exec(
            "CREATE COLLECTION proc_items (id TEXT PRIMARY KEY, z INT, a TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .unwrap();
    server
        .exec(
            "CREATE COLLECTION proc_log (id TEXT PRIMARY KEY, note TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO proc_items (id, z, a) VALUES \
             ('r1', 100, 'alpha'), \
             ('r2', 200, 'beta')",
        )
        .await
        .unwrap();

    server
        .exec(
            "CREATE PROCEDURE inspect_item(\
               target_id TEXT, \
               OUT out_z INT, \
               OUT out_a TEXT, \
               OUT out_calc INT\
             ) AS \
             BEGIN \
               DECLARE v_z INT := 0; \
               DECLARE v_a TEXT := 'init'; \
               DECLARE bonus INT; \
               bonus := 5; \
               SELECT z, a INTO v_z, v_a FROM proc_items WHERE id = target_id; \
               INSERT INTO proc_log (id, note) VALUES (target_id, v_a); \
               out_z := v_z; \
               out_a := v_a; \
               out_calc := v_z + bonus; \
             END",
        )
        .await
        .unwrap();

    let rows = server
        .query_named_rows("CALL inspect_item('r1')")
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("out_z").map(String::as_str), Some("100"));
    assert_eq!(rows[0].get("out_a").map(String::as_str), Some("alpha"));
    assert_eq!(rows[0].get("out_calc").map(String::as_str), Some("105"));

    // Extended-query execution (Parse/Bind/Execute) of a parameterised CALL.
    server
        .exec(
            "CREATE PROCEDURE log_item(target_id TEXT) AS \
             BEGIN \
               DECLARE v_a TEXT; \
               SELECT a INTO STRICT v_a FROM proc_items WHERE id = target_id; \
               INSERT INTO proc_log (id, note) VALUES (target_id, v_a); \
             END",
        )
        .await
        .unwrap();

    let call_stmt = server
        .client
        .prepare_typed("CALL log_item($1)", &[Type::TEXT])
        .await
        .expect("prepare CALL over extended query must succeed");
    server
        .client
        .execute(&call_stmt, &[&"r2"])
        .await
        .expect("execute CALL over extended query must succeed");

    let logged = server
        .client
        .query("SELECT note FROM proc_log WHERE id = $1", &[&"r2"])
        .await
        .expect("extended-query readback succeeds");
    assert_eq!(logged.len(), 1);
    assert_eq!(logged[0].get::<_, &str>("note"), "beta");
}

/// `SELECT ... INTO STRICT` errors on 0 rows (`returned no rows`) and >1 rows
/// (`more than one row`), while non-strict binds `NULL` on 0 rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn select_into_strict_enforces_zero_one_and_multiple_rows() {
    let server = TestServer::start().await;

    server
        .exec(
            "CREATE COLLECTION strict_items (id TEXT PRIMARY KEY, v INT) \
             WITH (engine='document_strict')",
        )
        .await
        .unwrap();
    server
        .exec("INSERT INTO strict_items (id, v) VALUES ('a', 10), ('b', 20)")
        .await
        .unwrap();

    server
        .exec(
            "CREATE PROCEDURE fetch_strict(target_id TEXT, OUT out_v INT) AS \
             BEGIN \
               DECLARE local_v INT := 0; \
               SELECT v INTO STRICT local_v FROM strict_items WHERE id = target_id; \
               out_v := local_v; \
             END",
        )
        .await
        .unwrap();
    server
        .exec(
            "CREATE PROCEDURE fetch_strict_all(OUT out_v INT) AS \
             BEGIN \
               DECLARE local_v INT := 0; \
               SELECT v INTO STRICT local_v FROM strict_items; \
               out_v := local_v; \
             END",
        )
        .await
        .unwrap();
    server
        .exec(
            "CREATE PROCEDURE fetch_lenient(target_id TEXT, OUT was_null TEXT) AS \
             BEGIN \
               DECLARE local_v INT := 77; \
               SELECT v INTO local_v FROM strict_items WHERE id = target_id; \
               IF local_v IS NULL THEN \
                 was_null := 'yes'; \
               ELSE \
                 was_null := 'no'; \
               END IF; \
             END",
        )
        .await
        .unwrap();

    // 1 matching row succeeds.
    let one = server
        .query_named_rows("CALL fetch_strict('a')")
        .await
        .unwrap();
    assert_eq!(one.len(), 1);
    assert_eq!(one[0].get("out_v").map(String::as_str), Some("10"));

    // 0 matching rows fails under STRICT.
    server
        .expect_error("CALL fetch_strict('missing')", "returned no rows")
        .await;

    // >1 matching rows fails under STRICT.
    server
        .expect_error("CALL fetch_strict_all()", "more than one row")
        .await;

    // 0 matching rows binds NULL under non-strict SELECT INTO.
    let lenient = server
        .query_named_rows("CALL fetch_lenient('missing')")
        .await
        .unwrap();
    assert_eq!(lenient.len(), 1);
    assert_eq!(lenient[0].get("was_null").map(String::as_str), Some("yes"));
}

/// `FOR` loops shadow a identically named `DECLARE` variable only for the
/// loop duration and restore it on exit (normal, `BREAK`, or exception).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn for_loop_shadows_declared_local_var_and_restores_after_loop() {
    let server = TestServer::start().await;

    server
        .exec(
            "CREATE PROCEDURE loop_shadow(OUT out_idx INT, OUT out_sum INT, OUT out_caught INT) AS \
             BEGIN \
               DECLARE idx INT := 99; \
               DECLARE total INT := 0; \
               FOR idx IN 1..5 LOOP \
                 total := total + idx; \
                 IF idx = 2 THEN \
                   BREAK; \
                 END IF; \
               END LOOP; \
               out_idx := idx; \
               out_sum := total; \
               FOR idx IN 1..3 LOOP \
                 IF idx = 1 THEN \
                   RAISE EXCEPTION 'loop_err'; \
                 END IF; \
               END LOOP; \
             EXCEPTION \
               WHEN OTHERS THEN \
                 out_caught := idx; \
             END",
        )
        .await
        .unwrap();

    let rows = server.query_named_rows("CALL loop_shadow()").await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("out_idx").map(String::as_str), Some("99"));
    assert_eq!(rows[0].get("out_sum").map(String::as_str), Some("3"));
    assert_eq!(rows[0].get("out_caught").map(String::as_str), Some("99"));
}
