// SPDX-License-Identifier: BUSL-1.1

//! Trigger NEW and OLD bindings keep typed nodedb_types::Value values so
//! DECIMAL arithmetic, TIMESTAMP interval arithmetic, and CAST(... AS TEXT)
//! work across BEFORE, SYNC AFTER, and ASYNC AFTER triggers.

use std::time::Duration;

use crate::harness::TestServer;

async fn run(server: &TestServer, statements: &[&str]) {
    for sql in statements {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
}

async fn wait_for_val(server: &TestServer, log_table: &str, id: &str) -> String {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let rows = server
            .query_text(&format!("SELECT val FROM {log_table} WHERE id = '{id}'"))
            .await
            .unwrap_or_else(|error| panic!("read {log_table}.{id}: {error}"));
        if let Some(val) = rows.into_iter().next() {
            return val;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{log_table} never received row '{id}'"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn check_typed_new_old(server: &TestServer, engine: &str, prefix: &str) {
    let src = format!("{prefix}_src");
    let log = format!("{prefix}_log");
    run(
        server,
        &[
            &format!(
                "CREATE COLLECTION {src} (id TEXT PRIMARY KEY, d DECIMAL(28,2), ts TIMESTAMP) \
                 WITH (engine='{engine}')"
            ),
            &format!(
                "CREATE COLLECTION {log} (id TEXT PRIMARY KEY, val TEXT, ts_out TIMESTAMP) \
                 WITH (engine='{engine}')"
            ),
            // Default (ASYNC) AFTER INSERT triggers exercising NEW.d and NEW.ts.
            &format!(
                "CREATE TRIGGER {prefix}_ai_d AFTER INSERT ON {src} FOR EACH ROW \
                 BEGIN INSERT INTO {log} (id, val) VALUES (NEW.id || '_ai_d', \
                 CAST(NEW.d + 0.05 AS TEXT)); END"
            ),
            &format!(
                "CREATE TRIGGER {prefix}_ai_ts AFTER INSERT ON {src} FOR EACH ROW \
                 BEGIN INSERT INTO {log} (id, val, ts_out) VALUES (NEW.id || '_ai_ts', \
                 CAST(NEW.ts + INTERVAL '2 hours' AS TEXT), NEW.ts + INTERVAL '2 hours'); END"
            ),
            // SYNC AFTER UPDATE triggers exercising OLD.d, OLD.ts, NEW.d, NEW.ts.
            &format!(
                "CREATE SYNC TRIGGER {prefix}_au_old AFTER UPDATE ON {src} FOR EACH ROW \
                 BEGIN INSERT INTO {log} (id, val) VALUES (OLD.id || '_au_od', \
                 CAST(OLD.d + 0.05 AS TEXT)); \
                 INSERT INTO {log} (id, val, ts_out) VALUES (OLD.id || '_au_ots', \
                 CAST(OLD.ts + INTERVAL '1 hour' AS TEXT), OLD.ts + INTERVAL '1 hour'); \
                 INSERT INTO {log} (id, val) VALUES (NEW.id || '_au_nd', \
                 CAST(NEW.d + 0.05 AS TEXT)); END"
            ),
            // SYNC AFTER DELETE trigger exercising OLD.ts arithmetic.
            &format!(
                "CREATE SYNC TRIGGER {prefix}_ad_old AFTER DELETE ON {src} FOR EACH ROW \
                 BEGIN INSERT INTO {log} (id, val, ts_out) VALUES (OLD.id || '_ad_ots', \
                 CAST(OLD.ts + INTERVAL '1 hour' AS TEXT), OLD.ts + INTERVAL '1 hour'); END"
            ),
            &format!(
                "INSERT INTO {src} (id, d, ts) VALUES \
                 ('r1', 123456789012345678.95, TIMESTAMP '2024-01-01 02:00:00')"
            ),
        ],
    )
    .await;

    assert_eq!(
        wait_for_val(server, &log, "r1_ai_d").await,
        "123456789012345679.00"
    );
    assert_eq!(
        wait_for_val(server, &log, "r1_ai_ts").await,
        "2024-01-01T04:00:00.000000Z"
    );
    let ai_ts_col = server
        .query_text(&format!("SELECT ts_out FROM {log} WHERE id = 'r1_ai_ts'"))
        .await
        .expect("read typed timestamp logged by AFTER INSERT trigger");
    assert_eq!(ai_ts_col, ["2024-01-01 04:00:00"]);

    run(
        server,
        &[&format!(
            "UPDATE {src} SET d = 123456789012345679.00, ts = TIMESTAMP '2024-01-01 05:00:00' \
             WHERE id = 'r1'"
        )],
    )
    .await;
    assert_eq!(
        wait_for_val(server, &log, "r1_au_od").await,
        "123456789012345679.00"
    );
    assert_eq!(
        wait_for_val(server, &log, "r1_au_ots").await,
        "2024-01-01T03:00:00.000000Z"
    );
    assert_eq!(
        wait_for_val(server, &log, "r1_au_nd").await,
        "123456789012345679.05"
    );

    run(server, &[&format!("DELETE FROM {src} WHERE id = 'r1'")]).await;
    assert_eq!(
        wait_for_val(server, &log, "r1_ad_ots").await,
        "2024-01-01T06:00:00.000000Z"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn trigger_new_and_old_keep_typed_values_strict() {
    let server = TestServer::start().await;
    check_typed_new_old(&server, "document_strict", "tr_typ_st").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn trigger_new_and_old_keep_typed_values_schemaless() {
    let server = TestServer::start().await;
    check_typed_new_old(&server, "document_schemaless", "tr_typ_sl").await;
}
