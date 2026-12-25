// SPDX-License-Identifier: BUSL-1.1

//! Wire regression tests for `#697` (Option B: `GENERATED ALWAYS AS` computed
//! on `columnar`, `kv`, `spatial`, and `timeseries`, explicit writes rejected,
//! `ALTER ADD COLUMN` allowed) and `#698` (DDL-time validation of unknown
//! columns, unknown functions, and unsupported user-defined functions).

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn generated_columns_work_on_columnar_kv_spatial_and_timeseries() {
    let server = TestServer::start().await;

    // ── columnar ──────────────────────────────────────────────────────────
    server
        .exec(
            "CREATE COLLECTION gen_col (id TEXT PRIMARY KEY, qty INT, \
             total INT GENERATED ALWAYS AS (qty * 10) STORED) WITH (engine='columnar')",
        )
        .await
        .expect("CREATE columnar");
    server
        .exec("INSERT INTO gen_col (id, qty) VALUES ('a', 5)")
        .await
        .expect("INSERT columnar");
    let explicit_err = server
        .exec("INSERT INTO gen_col (id, qty, total) VALUES ('b', 5, 99)")
        .await
        .expect_err("explicit generated value on columnar must fail");
    assert!(
        explicit_err.contains("generated column"),
        "unexpected error: {explicit_err}"
    );
    assert_eq!(
        server
            .query_rows("SELECT id, qty, total FROM gen_col ORDER BY id")
            .await
            .expect("SELECT columnar"),
        vec![vec!["a", "5", "50"]]
    );
    server
        .exec("UPDATE gen_col SET qty = 6 WHERE id = 'a'")
        .await
        .expect("UPDATE columnar");
    assert_eq!(
        server
            .query_rows("SELECT id, qty, total FROM gen_col WHERE id = 'a'")
            .await
            .expect("SELECT columnar after UPDATE"),
        vec![vec!["a", "6", "60"]]
    );
    let direct_upd_err = server
        .exec("UPDATE gen_col SET total = 99 WHERE id = 'a'")
        .await
        .expect_err("direct UPDATE of generated column on columnar must fail");
    assert!(
        direct_upd_err.contains("generated column"),
        "unexpected error: {direct_upd_err}"
    );

    // ── kv ────────────────────────────────────────────────────────────────
    server
        .exec(
            "CREATE COLLECTION gen_kv (k TEXT PRIMARY KEY, qty INT, \
             total INT GENERATED ALWAYS AS (qty * 10) STORED) WITH (engine='kv')",
        )
        .await
        .expect("CREATE kv");
    server
        .exec("INSERT INTO gen_kv (k, qty) VALUES ('a', 5)")
        .await
        .expect("INSERT kv");
    assert!(
        server
            .exec("INSERT INTO gen_kv (k, qty, total) VALUES ('b', 5, 99)")
            .await
            .is_err(),
        "explicit generated value on kv must fail"
    );
    assert_eq!(
        server
            .query_rows("SELECT k, qty, total FROM gen_kv")
            .await
            .expect("SELECT kv"),
        vec![vec!["a", "5", "50"]]
    );
    server
        .exec("UPDATE gen_kv SET qty = 6 WHERE k = 'a'")
        .await
        .expect("UPDATE kv");
    assert_eq!(
        server
            .query_rows("SELECT k, qty, total FROM gen_kv WHERE k = 'a'")
            .await
            .expect("SELECT kv after UPDATE"),
        vec![vec!["a", "6", "60"]]
    );

    // ── spatial ───────────────────────────────────────────────────────────
    server
        .exec(
            "CREATE COLLECTION gen_sp (id TEXT PRIMARY KEY, g GEOMETRY SPATIAL_INDEX, \
             qty INT, total INT GENERATED ALWAYS AS (qty * 10) STORED) WITH (engine='spatial')",
        )
        .await
        .expect("CREATE spatial");
    server
        .exec("INSERT INTO gen_sp (id, g, qty) VALUES ('a', ST_Point(1, 2), 5)")
        .await
        .expect("INSERT spatial");
    assert!(
        server
            .exec("INSERT INTO gen_sp (id, g, qty, total) VALUES ('b', ST_Point(1, 2), 5, 99)")
            .await
            .is_err(),
        "explicit generated value on spatial must fail"
    );
    assert_eq!(
        server
            .query_rows("SELECT id, qty, total FROM gen_sp")
            .await
            .expect("SELECT spatial"),
        vec![vec!["a", "5", "50"]]
    );
    server
        .exec("UPDATE gen_sp SET qty = 6 WHERE id = 'a'")
        .await
        .expect("UPDATE spatial");
    assert_eq!(
        server
            .query_rows("SELECT id, qty, total FROM gen_sp WHERE id = 'a'")
            .await
            .expect("SELECT spatial after UPDATE"),
        vec![vec!["a", "6", "60"]]
    );

    // ── timeseries ────────────────────────────────────────────────────────
    server
        .exec(
            "CREATE COLLECTION gen_ts (ts TIMESTAMP TIME_KEY, qty INT, \
             total INT GENERATED ALWAYS AS (qty * 10) STORED) WITH (engine='timeseries')",
        )
        .await
        .expect("CREATE timeseries");
    server
        .exec("INSERT INTO gen_ts (ts, qty) VALUES ('2026-01-01 00:00:00', 5)")
        .await
        .expect("INSERT timeseries");
    assert!(
        server
            .exec("INSERT INTO gen_ts (ts, qty, total) VALUES ('2026-01-01 00:00:01', 5, 99)")
            .await
            .is_err(),
        "explicit generated value on timeseries must fail"
    );
    assert_eq!(
        server
            .query_rows("SELECT qty, total FROM gen_ts")
            .await
            .expect("SELECT timeseries"),
        vec![vec!["5", "50"]]
    );

    // ── ALTER ADD COLUMN on columnar (refused: no row-wise backfill) ─────
    server
        .exec("CREATE COLLECTION gen_alt (id TEXT PRIMARY KEY, qty INT) WITH (engine='columnar')")
        .await
        .expect("CREATE gen_alt");
    server
        .exec("INSERT INTO gen_alt (id, qty) VALUES ('x', 7)")
        .await
        .expect("INSERT gen_alt");
    let alter_err = server
        .exec(
            "ALTER COLLECTION gen_alt ADD COLUMN total INT \
             GENERATED ALWAYS AS (qty * 10) STORED",
        )
        .await
        .expect_err("ALTER ADD COLUMN GENERATED on columnar must refuse without backfill");
    assert!(
        alter_err.contains("GENERATED column cannot be added"),
        "unexpected error: {alter_err}"
    );

    // ── KV ON CONFLICT DO UPDATE + PK reference + mixed-case dep ──────────
    server
        .exec(
            "CREATE COLLECTION gen_kv_adv (k TEXT PRIMARY KEY, qty INT, \
             total INT GENERATED ALWAYS AS (Qty * 10) STORED, \
             tag TEXT GENERATED ALWAYS AS (k || '_tag') STORED) WITH (engine='kv')",
        )
        .await
        .expect("CREATE gen_kv_adv");
    server
        .exec("INSERT INTO gen_kv_adv (k, qty) VALUES ('p1', 3)")
        .await
        .expect("INSERT gen_kv_adv");
    assert_eq!(
        server
            .query_rows("SELECT k, qty, total, tag FROM gen_kv_adv WHERE k = 'p1'")
            .await
            .expect("SELECT gen_kv_adv"),
        vec![vec!["p1", "3", "30", "p1_tag"]]
    );
    server
        .exec(
            "INSERT INTO gen_kv_adv (k, qty) VALUES ('p1', 8) \
             ON CONFLICT (k) DO UPDATE SET qty = 8",
        )
        .await
        .expect("UPSERT gen_kv_adv");
    assert_eq!(
        server
            .query_rows("SELECT k, qty, total, tag FROM gen_kv_adv WHERE k = 'p1'")
            .await
            .expect("SELECT gen_kv_adv after UPSERT"),
        vec![vec!["p1", "8", "80", "p1_tag"]]
    );
    assert!(
        server
            .exec(
                "INSERT INTO gen_kv_adv (k, qty) VALUES ('p1', 9) \
                 ON CONFLICT (k) DO UPDATE SET total = 99",
            )
            .await
            .is_err(),
        "ON CONFLICT DO UPDATE targeting generated column must fail"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_collection_validates_generated_column_expressions() {
    let server = TestServer::start().await;

    let unknown_col = server
        .exec(
            "CREATE COLLECTION bad_col (id TEXT PRIMARY KEY, qty INT, \
             total INT GENERATED ALWAYS AS (no_such_col * 10) STORED) \
             WITH (engine='document_strict')",
        )
        .await
        .expect_err("unknown column in GENERATED must fail");
    assert!(
        unknown_col.contains("unknown column"),
        "unexpected error: {unknown_col}"
    );

    let unknown_fn = server
        .exec(
            "CREATE COLLECTION bad_fn (id TEXT PRIMARY KEY, qty INT, \
             total INT GENERATED ALWAYS AS (no_such_fn(qty)) STORED) \
             WITH (engine='document_strict')",
        )
        .await
        .expect_err("unknown function in GENERATED must fail");
    assert!(
        unknown_fn.contains("does not exist"),
        "unexpected error: {unknown_fn}"
    );

    server
        .exec("CREATE FUNCTION times_ten(n INT) RETURNS INT AS SELECT n * 10")
        .await
        .expect("CREATE FUNCTION");
    let udf_err = server
        .exec(
            "CREATE COLLECTION bad_udf (id TEXT PRIMARY KEY, qty INT, \
             total INT GENERATED ALWAYS AS (times_ten(qty)) STORED) \
             WITH (engine='document_strict')",
        )
        .await
        .expect_err("UDF in GENERATED must fail with clear message");
    assert!(
        udf_err.contains("user-defined function"),
        "unexpected error: {udf_err}"
    );
}
