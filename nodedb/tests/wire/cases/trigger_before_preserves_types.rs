// SPDX-License-Identifier: BUSL-1.1

//! BEFORE triggers on schemaless and strict collections keep untouched
//! TIMESTAMP and DECIMAL column types intact on disk instead of flattening
//! them to text.

use crate::harness::TestServer;

async fn run(server: &TestServer, statements: &[&str]) {
    for sql in statements {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
}

async fn check_before_trigger_preserves_types(server: &TestServer, engine: &str, prefix: &str) {
    let table = format!("{prefix}_tbef");
    let trigger_ins = format!("{prefix}_tr_bi");
    let trigger_upd = format!("{prefix}_tr_bu");
    run(
        server,
        &[
            &format!(
                "CREATE COLLECTION {table} (id TEXT PRIMARY KEY, d DECIMAL(28,2), \
                 ts TIMESTAMP, tag TEXT) WITH (engine='{engine}')"
            ),
            &format!(
                "CREATE TRIGGER {trigger_ins} BEFORE INSERT ON {table} FOR EACH ROW \
                 BEGIN NEW.tag := 'ok'; END"
            ),
            &format!(
                "CREATE TRIGGER {trigger_upd} BEFORE UPDATE ON {table} FOR EACH ROW \
                 BEGIN NEW.tag := 'upd'; END"
            ),
            &format!(
                "INSERT INTO {table} (id, d, ts, tag) VALUES \
                 ('b1', 123456789012345678.95, TIMESTAMP '2024-01-01 02:00:00', 'raw')"
            ),
        ],
    )
    .await;

    let d_add = server
        .query_text(&format!("SELECT d + 0.05 FROM {table} WHERE id = 'b1'"))
        .await
        .expect("decimal arithmetic after BEFORE INSERT");
    assert_eq!(d_add, ["123456789012345679.00"]);

    let ts_add = server
        .query_text(&format!(
            "SELECT ts + INTERVAL '2 hours' FROM {table} WHERE id = 'b1'"
        ))
        .await
        .expect("timestamp arithmetic after BEFORE INSERT");
    assert_eq!(ts_add, ["2024-01-01 04:00:00"]);

    let tag = server
        .query_text(&format!("SELECT tag FROM {table} WHERE id = 'b1'"))
        .await
        .expect("mutated tag after BEFORE INSERT");
    assert_eq!(tag, ["ok"]);

    // ON CONFLICT DO UPDATE (UPSERT) with BEFORE UPDATE trigger.
    run(
        server,
        &[&format!(
            "INSERT INTO {table} (id, d, ts, tag) VALUES \
             ('b1', 123456789012345678.95, TIMESTAMP '2024-01-01 02:00:00', 'raw2') \
             ON CONFLICT (id) DO UPDATE SET tag = 'conflict'"
        )],
    )
    .await;

    let d_after_upsert = server
        .query_text(&format!("SELECT d + 0.05 FROM {table} WHERE id = 'b1'"))
        .await
        .expect("decimal arithmetic after BEFORE UPDATE upsert");
    assert_eq!(d_after_upsert, ["123456789012345679.00"]);

    let ts_after_upsert = server
        .query_text(&format!(
            "SELECT ts + INTERVAL '2 hours' FROM {table} WHERE id = 'b1'"
        ))
        .await
        .expect("timestamp arithmetic after BEFORE UPDATE upsert");
    assert_eq!(ts_after_upsert, ["2024-01-01 04:00:00"]);

    let tag_after_upsert = server
        .query_text(&format!("SELECT tag FROM {table} WHERE id = 'b1'"))
        .await
        .expect("mutated tag after BEFORE UPDATE upsert");
    assert_eq!(tag_after_upsert, ["upd"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn before_trigger_preserves_types_schemaless() {
    let server = TestServer::start().await;
    check_before_trigger_preserves_types(&server, "document_schemaless", "tr_bef_sl").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn before_trigger_preserves_types_strict() {
    let server = TestServer::start().await;
    check_before_trigger_preserves_types(&server, "document_strict", "tr_bef_st").await;
}

async fn check_before_trigger_decimal_arithmetic(server: &TestServer, engine: &str, prefix: &str) {
    let table = format!("{prefix}_dec");
    run(
        server,
        &[
            &format!(
                "CREATE COLLECTION {table} (id INT PRIMARY KEY, amount DECIMAL(28,2), tag TEXT) \
                 WITH (engine='{engine}')"
            ),
            &format!(
                "CREATE TRIGGER {prefix}_lit BEFORE INSERT ON {table} FOR EACH ROW \
                 BEGIN IF NEW.id = 1 THEN NEW.amount := 123456789012345678.95; END IF; END"
            ),
            &format!(
                "CREATE TRIGGER {prefix}_add1 BEFORE INSERT ON {table} FOR EACH ROW \
                 BEGIN IF NEW.id = 2 THEN NEW.amount := NEW.amount + 1; END IF; END"
            ),
            &format!(
                "CREATE TRIGGER {prefix}_add05 BEFORE INSERT ON {table} FOR EACH ROW \
                 BEGIN IF NEW.id = 3 THEN NEW.amount := NEW.amount + 0.05; END IF; END"
            ),
            &format!(
                "CREATE TRIGGER {prefix}_neg BEFORE INSERT ON {table} FOR EACH ROW \
                 BEGIN IF NEW.id = 4 THEN NEW.amount := -NEW.amount; END IF; END"
            ),
            &format!(
                "CREATE TRIGGER {prefix}_cmp BEFORE INSERT ON {table} FOR EACH ROW \
                 BEGIN IF NEW.id = 5 THEN \
                 IF NEW.amount = 123456789012345678.94 THEN NEW.tag := 'rounded'; \
                 ELSE NEW.tag := 'exact'; END IF; END IF; END"
            ),
            &format!(
                "INSERT INTO {table} (id, amount, tag) VALUES \
                 (1, 0.00, 'lit'), \
                 (2, 123456789012345678.95, 'add1'), \
                 (3, 123456789012345678.90, 'add05'), \
                 (4, 123456789012345678.95, 'neg'), \
                 (5, 123456789012345678.95, 'init')"
            ),
            &format!(
                "CREATE PROCEDURE {prefix}_proc() AS BEGIN \
                 DECLARE v DECIMAL := 123456789012345678.90; \
                 v := v + 0.05; \
                 INSERT INTO {table} (id, amount, tag) VALUES (6, v, 'proc'); END"
            ),
            &format!("CALL {prefix}_proc()"),
        ],
    )
    .await;

    assert_eq!(
        server
            .query_rows(&format!("SELECT id, amount, tag FROM {table} ORDER BY id"))
            .await
            .expect("select exact trigger and procedure decimals"),
        [
            ["1", "123456789012345678.95", "lit"],
            ["2", "123456789012345679.95", "add1"],
            ["3", "123456789012345678.95", "add05"],
            ["4", "-123456789012345678.95", "neg"],
            ["5", "123456789012345678.95", "exact"],
            ["6", "123456789012345678.95", "proc"],
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn before_trigger_and_procedure_decimal_assignments_stay_exact() {
    let server = TestServer::start().await;
    check_before_trigger_decimal_arithmetic(&server, "document_strict", "tr_dec_st").await;
    check_before_trigger_decimal_arithmetic(&server, "document_schemaless", "tr_dec_sl").await;
}
