// SPDX-License-Identifier: BUSL-1.1

//! End-to-end tests ensuring `SYNC` triggers (`BEFORE`, `SYNC AFTER ROW`,
//! `SYNC AFTER STATEMENT`) fire for DML executed inside stored procedures
//! (`CALL ...`), roll back the entire procedure transaction on trigger
//! exception, and stop recursive cascades at the cascade-depth limit.

use crate::harness::TestServer;

const STRICT_ACCT: &str = "(id TEXT PRIMARY KEY, balance INT) WITH (engine='document_strict')";
const STRICT_LOG: &str = "(id TEXT PRIMARY KEY, event TEXT) WITH (engine='document_strict')";
const STRICT_COUNTER: &str = "(id TEXT PRIMARY KEY, v INT) WITH (engine='document_strict')";

async fn exec(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn scalar(server: &TestServer, sql: &str) -> String {
    let rows = server
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    rows[0][0].clone()
}

/// `SYNC AFTER UPDATE FOR EACH ROW` raising an exception refuses `CALL` and
/// leaves the account balance unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sync_after_update_row_trigger_rejects_call_and_preserves_balance() {
    let server = TestServer::start().await;
    exec(
        &server,
        &format!("CREATE COLLECTION accounts {STRICT_ACCT}"),
    )
    .await;
    exec(
        &server,
        "INSERT INTO accounts (id, balance) VALUES ('acc1', 100)",
    )
    .await;
    exec(
        &server,
        "CREATE SYNC TRIGGER enforce_balance AFTER UPDATE ON accounts \
         FOR EACH ROW \
         BEGIN \
           IF NEW.balance < 0 THEN \
             RAISE EXCEPTION 'insufficient funds'; \
           END IF; \
         END",
    )
    .await;
    exec(
        &server,
        "CREATE PROCEDURE withdraw(acct TEXT, amt INT) AS \
         BEGIN \
           UPDATE accounts SET balance = balance - amt WHERE id = acct; \
         END",
    )
    .await;

    server
        .expect_error("CALL withdraw('acc1', 500)", "insufficient funds")
        .await;

    assert_eq!(
        scalar(&server, "SELECT balance FROM accounts WHERE id = 'acc1'").await,
        "100"
    );
}

/// Multi-statement procedure: statement 1 succeeds, statement 2 fires a
/// `SYNC` trigger raising an exception -> statement 1 is rolled back too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_statement_procedure_rolls_back_on_trigger_exception() {
    let server = TestServer::start().await;
    exec(
        &server,
        &format!("CREATE COLLECTION accounts {STRICT_ACCT}"),
    )
    .await;
    exec(&server, &format!("CREATE COLLECTION ledger {STRICT_LOG}")).await;
    exec(
        &server,
        "INSERT INTO accounts (id, balance) VALUES ('acc1', 100)",
    )
    .await;
    exec(
        &server,
        "CREATE SYNC TRIGGER enforce_balance AFTER UPDATE ON accounts \
         FOR EACH ROW \
         BEGIN \
           IF NEW.balance < 0 THEN \
             RAISE EXCEPTION 'negative balance refused'; \
           END IF; \
         END",
    )
    .await;
    exec(
        &server,
        "CREATE PROCEDURE withdraw_with_log(entry_id TEXT, acct TEXT, amt INT) AS \
         BEGIN \
           INSERT INTO ledger (id, event) VALUES (entry_id, 'debit'); \
           UPDATE accounts SET balance = balance - amt WHERE id = acct; \
         END",
    )
    .await;

    server
        .expect_error(
            "CALL withdraw_with_log('l1', 'acc1', 500)",
            "negative balance refused",
        )
        .await;

    assert_eq!(
        scalar(&server, "SELECT balance FROM accounts WHERE id = 'acc1'").await,
        "100"
    );
    let ledger_rows = server
        .query_rows("SELECT id FROM ledger WHERE id = 'l1'")
        .await
        .unwrap_or_else(|e| panic!("SELECT ledger failed: {e}"));
    assert!(
        ledger_rows.is_empty(),
        "statement 1 should have rolled back, got {ledger_rows:?}"
    );
}

/// `BEFORE INSERT` and `BEFORE UPDATE` triggers mutating `NEW` apply to
/// writes executed inside `CALL`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn before_insert_and_update_trigger_mutates_new_in_call() {
    let server = TestServer::start().await;
    exec(&server, &format!("CREATE COLLECTION items {STRICT_ACCT}")).await;
    exec(
        &server,
        "CREATE TRIGGER clamp_insert BEFORE INSERT ON items \
         FOR EACH ROW \
         BEGIN \
           IF NEW.balance < 10 THEN \
             NEW.balance := 10; \
           END IF; \
         END",
    )
    .await;
    exec(
        &server,
        "CREATE TRIGGER clamp_update BEFORE UPDATE ON items \
         FOR EACH ROW \
         BEGIN \
           IF NEW.balance > 50 THEN \
             NEW.balance := 50; \
           END IF; \
         END",
    )
    .await;
    exec(
        &server,
        "CREATE PROCEDURE create_and_set(item_id TEXT, initial INT, updated INT) AS \
         BEGIN \
           INSERT INTO items (id, balance) VALUES (item_id, initial); \
           UPDATE items SET balance = updated WHERE id = item_id; \
         END",
    )
    .await;
    exec(
        &server,
        "CREATE PROCEDURE create_only(item_id TEXT, initial INT) AS \
         BEGIN \
           INSERT INTO items (id, balance) VALUES (item_id, initial); \
         END",
    )
    .await;

    exec(&server, "CALL create_only('a', 3)").await;
    assert_eq!(
        scalar(&server, "SELECT balance FROM items WHERE id = 'a'").await,
        "10"
    );

    exec(&server, "CALL create_and_set('b', 20, 999)").await;
    assert_eq!(
        scalar(&server, "SELECT balance FROM items WHERE id = 'b'").await,
        "50"
    );
}

/// `SYNC AFTER STATEMENT` trigger fires once for writes inside `CALL`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sync_after_statement_trigger_fires_inside_call() {
    let server = TestServer::start().await;
    exec(&server, &format!("CREATE COLLECTION orders {STRICT_ACCT}")).await;
    exec(
        &server,
        &format!("CREATE COLLECTION counter {STRICT_COUNTER}"),
    )
    .await;
    exec(&server, "INSERT INTO counter (id, v) VALUES ('c', 0)").await;
    exec(
        &server,
        "CREATE SYNC TRIGGER bump_on_insert AFTER INSERT ON orders \
         FOR EACH STATEMENT \
         BEGIN \
           UPDATE counter SET v = v + 1 WHERE id = 'c'; \
         END",
    )
    .await;
    exec(
        &server,
        "CREATE PROCEDURE seed_orders() AS \
         BEGIN \
           INSERT INTO orders (id, balance) VALUES ('o1', 10), ('o2', 20); \
         END",
    )
    .await;

    exec(&server, "CALL seed_orders()").await;
    assert_eq!(
        scalar(&server, "SELECT v FROM counter WHERE id = 'c'").await,
        "1"
    );
}

/// `INSERT`, `UPDATE`, `DELETE`, and `UPSERT` inside `CALL` all fire `SYNC`
/// triggers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn insert_update_delete_upsert_inside_call_fire_sync_triggers() {
    let server = TestServer::start().await;
    exec(&server, &format!("CREATE COLLECTION items {STRICT_ACCT}")).await;
    exec(
        &server,
        &format!("CREATE COLLECTION counter {STRICT_COUNTER}"),
    )
    .await;
    exec(&server, "INSERT INTO counter (id, v) VALUES ('ins', 0)").await;
    exec(&server, "INSERT INTO counter (id, v) VALUES ('upd', 0)").await;
    exec(&server, "INSERT INTO counter (id, v) VALUES ('del', 0)").await;
    exec(
        &server,
        "CREATE SYNC TRIGGER t_ins AFTER INSERT ON items \
         FOR EACH ROW \
         BEGIN \
           UPDATE counter SET v = v + 1 WHERE id = 'ins'; \
         END",
    )
    .await;
    exec(
        &server,
        "CREATE SYNC TRIGGER t_upd AFTER UPDATE ON items \
         FOR EACH ROW \
         BEGIN \
           UPDATE counter SET v = v + 1 WHERE id = 'upd'; \
         END",
    )
    .await;
    exec(
        &server,
        "CREATE SYNC TRIGGER t_del AFTER DELETE ON items \
         FOR EACH ROW \
         BEGIN \
           UPDATE counter SET v = v + 1 WHERE id = 'del'; \
         END",
    )
    .await;
    exec(
        &server,
        "CREATE PROCEDURE exercise_dml() AS \
         BEGIN \
           INSERT INTO items (id, balance) VALUES ('k1', 1); \
           UPDATE items SET balance = 2 WHERE id = 'k1'; \
           UPSERT INTO items (id, balance) VALUES ('k1', 3); \
           DELETE FROM items WHERE id = 'k1'; \
         END",
    )
    .await;

    exec(&server, "CALL exercise_dml()").await;
    assert_eq!(
        scalar(&server, "SELECT v FROM counter WHERE id = 'ins'").await,
        "1"
    );
    assert_eq!(
        scalar(&server, "SELECT v FROM counter WHERE id = 'upd'").await,
        "2"
    );
    assert_eq!(
        scalar(&server, "SELECT v FROM counter WHERE id = 'del'").await,
        "1"
    );
}

/// A `SYNC` trigger fired from `CALL` that writes back to its own collection
/// executes once and does not refire itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sync_trigger_body_writing_own_collection_does_not_refire_in_call() {
    let server = TestServer::start().await;
    exec(&server, &format!("CREATE COLLECTION ping {STRICT_COUNTER}")).await;
    exec(&server, "INSERT INTO ping (id, v) VALUES ('p', 0)").await;
    exec(
        &server,
        "CREATE SYNC TRIGGER self_write AFTER UPDATE ON ping \
         FOR EACH ROW \
         BEGIN \
           UPDATE ping SET v = v + 1 WHERE id = 'p'; \
         END",
    )
    .await;
    exec(
        &server,
        "CREATE PROCEDURE bump_ping() AS \
         BEGIN \
           UPDATE ping SET v = v + 1 WHERE id = 'p'; \
         END",
    )
    .await;

    exec(&server, "CALL bump_ping()").await;

    // Procedure increments 0 -> 1; trigger body increments 1 -> 2 without refiring.
    assert_eq!(
        scalar(&server, "SELECT v FROM ping WHERE id = 'p'").await,
        "2"
    );
}
