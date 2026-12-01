// SPDX-License-Identifier: BUSL-1.1

//! `CREATE TRIGGER ... WITH (EXECUTION = SYNC | DEFERRED)` parses cleanly and
//! registers the requested execution mode.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_trigger_with_execution_option_registers_sync_and_deferred() {
    let server = TestServer::start().await;

    server.exec("CREATE COLLECTION trg_src").await.unwrap();
    server.exec("CREATE COLLECTION trg_log").await.unwrap();

    server
        .exec(
            "CREATE TRIGGER trg_sync AFTER INSERT ON trg_src FOR EACH ROW \
             WITH (EXECUTION = SYNC) \
             $$ BEGIN INSERT INTO trg_log (id, src_id) VALUES (NEW.id || '_s', NEW.id); END; $$",
        )
        .await
        .expect("WITH (EXECUTION = SYNC) must succeed");

    server
        .exec(
            "CREATE TRIGGER trg_def AFTER UPDATE ON trg_src FOR EACH ROW \
             WITH (EXECUTION = DEFERRED) \
             $$ BEGIN INSERT INTO trg_log (id, src_id) VALUES (NEW.id || '_d', NEW.id); END; $$",
        )
        .await
        .expect("WITH (EXECUTION = DEFERRED) must succeed");

    let rows = server.query_named_rows("SHOW TRIGGERS").await.unwrap();
    for (name, expected_mode) in [("trg_sync", "SYNC"), ("trg_def", "DEFERRED")] {
        let row = rows
            .iter()
            .find(|r| r.get("name").map(String::as_str) == Some(name))
            .unwrap_or_else(|| panic!("SHOW TRIGGERS must list {name}: {rows:?}"));
        let exec_mode = row.get("execution").map(String::as_str).unwrap_or("");
        assert!(
            exec_mode.eq_ignore_ascii_case(expected_mode),
            "trigger {name} execution must be {expected_mode}, got {exec_mode:?}"
        );
    }

    // Invalid WITH option must still fail.
    server
        .exec(
            "CREATE TRIGGER trg_bad AFTER INSERT ON trg_src FOR EACH ROW \
             WITH (EXECUTION = INVALID) \
             BEGIN INSERT INTO trg_log (id, src_id) VALUES (NEW.id, NEW.id); END;",
        )
        .await
        .expect_err("invalid EXECUTION mode must be refused");
}
