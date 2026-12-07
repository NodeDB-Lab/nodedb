// SPDX-License-Identifier: BUSL-1.1

//! End-to-end pgwire tests for:
//! - `CALL` `EXECUTE` permission enforcement (42501)
//! - `CALL` constant-only argument validation (42804)
//! - Audit log truncation / deletion refusal for every caller (42501)
//! - Server-run trigger body closed statement allowlist (42501)

use crate::harness::TestServer;

fn test_secret(tag: &str) -> String {
    format!("wire-test-{tag}-91")
}

async fn connect_user(
    server: &TestServer,
    user: &str,
    pw: &str,
) -> (tokio_postgres::Client, tokio::task::JoinHandle<()>) {
    server
        .connect_as(user, pw)
        .await
        .unwrap_or_else(|e| panic!("connect as {user}: {e}"))
}

async fn err_sqlstate(client: &tokio_postgres::Client, sql: &str) -> (String, String) {
    let Err(err) = client.simple_query(sql).await else {
        panic!("expected SQL error for: {sql}");
    };
    let db = err
        .as_db_error()
        .unwrap_or_else(|| panic!("expected DbError for '{sql}', got: {err:?}"));
    (db.code().code().to_string(), db.message().to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn call_enforces_execute_permission_and_constant_only_arguments() {
    let server = TestServer::start().await;
    let pw_unpriv = test_secret("unpriv");
    let pw_mon = test_secret("mon");
    let pw_owner = test_secret("owner");
    let pw_rw = test_secret("rw");

    server
        .exec("CREATE COLLECTION call_log (id TEXT PRIMARY KEY, val INT) WITH (engine='document_strict')")
        .await
        .unwrap();
    server.exec("CREATE ROLE no_exec_role").await.unwrap();
    server
        .exec(&format!(
            "CREATE USER call_denied WITH PASSWORD '{pw_unpriv}' ROLE no_exec_role"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE USER call_monitor WITH PASSWORD '{pw_mon}' ROLE monitor"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE USER call_owner WITH PASSWORD '{pw_owner}' ROLE no_exec_role"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE USER call_rw WITH PASSWORD '{pw_rw}' ROLE readwrite"
        ))
        .await
        .unwrap();

    // Superuser creates a parameterized procedure.
    server
        .exec(
            "CREATE PROCEDURE log_entry(tag TEXT, num INT) AS \
             BEGIN \
               INSERT INTO call_log (id, val) VALUES (tag, num); \
             END",
        )
        .await
        .unwrap();

    // Temporarily promote `call_owner` to tenant_admin so they create and own
    // `owner_proc`, then revoke tenant_admin. Ownership alone authorizes CALL.
    server
        .exec("GRANT ROLE tenant_admin TO call_owner")
        .await
        .unwrap();
    let (owner_tmp, h_owner_tmp) = connect_user(&server, "call_owner", &pw_owner).await;
    owner_tmp
        .simple_query(
            "CREATE PROCEDURE owner_proc() AS \
             BEGIN \
               INSERT INTO call_log (id, val) VALUES ('from_owner', 7); \
             END",
        )
        .await
        .unwrap();
    drop(owner_tmp);
    h_owner_tmp.abort();
    server
        .exec("REVOKE ROLE tenant_admin FROM call_owner")
        .await
        .unwrap();

    let (denied_client, h_denied) = connect_user(&server, "call_denied", &pw_unpriv).await;
    let (mon_client, h_mon) = connect_user(&server, "call_monitor", &pw_mon).await;
    let (owner_client, h_owner) = connect_user(&server, "call_owner", &pw_owner).await;
    let (rw_client, h_rw) = connect_user(&server, "call_rw", &pw_rw).await;

    // 1. Unauthorized callers fail with 42501 before existence checks (including
    //    for nonexistent procedures so existence cannot be probed).
    for (label, client, sql) in [
        ("custom role", &denied_client, "CALL log_entry('nope', 1)"),
        ("monitor role", &mon_client, "CALL log_entry('nope', 1)"),
        (
            "custom role probing nonexistent proc",
            &denied_client,
            "CALL nonexistent_proc()",
        ),
    ] {
        let (code, _) = err_sqlstate(client, sql).await;
        assert_eq!(code, "42501", "{label} must be refused with 42501");
    }

    // 2. Owner and ReadWrite role can CALL without explicit GRANT EXECUTE.
    owner_client
        .simple_query("CALL owner_proc()")
        .await
        .expect("procedure owner must be able to CALL own procedure");
    rw_client
        .simple_query("CALL log_entry('via_rw', 10)")
        .await
        .expect("ReadWrite role carries Execute permission");

    // 3. Explicit user grant opens CALL; REVOKE closes it; role grant opens it.
    server
        .exec("GRANT EXECUTE ON PROCEDURE log_entry TO call_denied")
        .await
        .unwrap();
    denied_client
        .simple_query("CALL log_entry('via_user_grant', 11)")
        .await
        .expect("explicit user GRANT EXECUTE must permit CALL");

    server
        .exec("REVOKE EXECUTE ON PROCEDURE log_entry FROM call_denied")
        .await
        .unwrap();
    let (code, _) = err_sqlstate(&denied_client, "CALL log_entry('after_revoke', 12)").await;
    assert_eq!(code, "42501", "revoked user must be denied with 42501");

    server
        .exec("GRANT EXECUTE ON PROCEDURE log_entry TO no_exec_role")
        .await
        .unwrap();
    denied_client
        .simple_query("CALL log_entry('via_role_grant', 13)")
        .await
        .expect("role GRANT EXECUTE must permit CALL");

    // 4. Constant expressions and safely quoted strings succeed without injection.
    server
        .exec("CALL log_entry('folded', 1 + 2)")
        .await
        .expect("folded constant arithmetic must succeed");
    server
        .exec("CALL log_entry('x''; DROP TABLE call_log; --', -5)")
        .await
        .expect("quoted string carrying SQL metacharacters must stay literal");

    // 5. Non-constant expressions / subqueries / bare identifiers fail with 42804.
    for bad_call in [
        "CALL log_entry(bare_column_ident, 1)",
        "CALL log_entry((SELECT 'x'), 1)",
        "CALL log_entry('ok', (SELECT 1))",
        "CALL log_entry('ok', col_a + 1)",
        "CALL log_entry('ok', unknown_udf(1))",
    ] {
        let (code, _) = err_sqlstate(&server.client, bad_call).await;
        assert_eq!(code, "42804", "'{bad_call}' must be rejected with 42804");
    }

    // Trailing junk or empty comma slots fail syntax check (42601).
    for malformed in [
        "CALL log_entry('ok', 1) extra_tokens",
        "CALL log_entry('ok', 1, )",
    ] {
        let (code, _) = err_sqlstate(&server.client, malformed).await;
        assert_eq!(code, "42601", "'{malformed}' must fail with 42601");
    }

    // Verify expected rows landed intact and call_log was not dropped.
    let rows = server
        .query_text("SELECT id FROM call_log ORDER BY id")
        .await
        .unwrap();
    assert!(rows.contains(&"from_owner".to_string()));
    assert!(rows.contains(&"via_rw".to_string()));
    assert!(rows.contains(&"via_user_grant".to_string()));
    assert!(rows.contains(&"via_role_grant".to_string()));
    assert!(rows.contains(&"folded".to_string()));
    assert!(rows.contains(&"x'; DROP TABLE call_log; --".to_string()));
    assert!(!rows.contains(&"nope".to_string()));
    assert!(!rows.contains(&"after_revoke".to_string()));

    drop(denied_client);
    drop(mon_client);
    drop(owner_client);
    drop(rw_client);
    h_denied.abort();
    h_mon.abort();
    h_owner.abort();
    h_rw.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn truncate_and_delete_audit_refused_for_every_caller_including_superuser() {
    let server = TestServer::start().await;
    let pw = test_secret("audit");

    server
        .exec(&format!("CREATE USER audit_admin WITH PASSWORD '{pw}'"))
        .await
        .unwrap();
    server
        .exec("GRANT ROLE tenant_admin TO audit_admin")
        .await
        .unwrap();

    let (admin_client, h_admin) = connect_user(&server, "audit_admin", &pw).await;

    // Seed audit entries.
    server
        .exec("CREATE COLLECTION audit_seed_coll")
        .await
        .unwrap();

    for sql in [
        "TRUNCATE AUDIT",
        "TRUNCATE AUDIT LOG",
        "TRUNCATE AUDIT_LOG",
        "DELETE AUDIT",
        "DELETE AUDIT LOG",
        "CLEAR AUDIT",
        "/* nested /* comment */ */ TRUNCATE   AUDIT",
        "-- line comment\nDELETE\tAUDIT",
        "DELETE FROM _system.audit_log",
        "TRUNCATE TABLE _system.audit_log",
    ] {
        let (code, _) = err_sqlstate(&server.client, sql).await;
        assert_eq!(
            code, "42501",
            "superuser '{sql}' must be refused with 42501"
        );

        let (code_admin, _) = err_sqlstate(&admin_client, sql).await;
        assert_eq!(
            code_admin, "42501",
            "tenant_admin '{sql}' must be refused with 42501"
        );
    }

    // Even inside a stored procedure, TRUNCATE/DELETE AUDIT and _system.audit_log
    // mutations are refused with 42501.
    server
        .exec("CREATE PROCEDURE wipe_audit() AS BEGIN DELETE AUDIT; END")
        .await
        .unwrap();
    server
        .exec("CREATE PROCEDURE wipe_sys_audit() AS BEGIN DELETE FROM _system.audit_log; END")
        .await
        .unwrap();
    for proc_call in ["CALL wipe_audit()", "CALL wipe_sys_audit()"] {
        let (code, _) = err_sqlstate(&server.client, proc_call).await;
        assert_eq!(code, "42501", "'{proc_call}' must fail with 42501");
    }

    // Unqualified user collections named `audit_log` still work normally.
    server
        .exec("CREATE COLLECTION audit_log (id TEXT PRIMARY KEY) WITH (engine='document_strict')")
        .await
        .unwrap();
    server
        .exec("INSERT INTO audit_log (id) VALUES ('row1')")
        .await
        .unwrap();
    server
        .exec("DELETE FROM audit_log WHERE id = 'row1'")
        .await
        .unwrap();

    // System audit log remains intact.
    let audit_rows = server.query_text("SHOW AUDIT LOG LIMIT 5").await.unwrap();
    assert!(!audit_rows.is_empty(), "audit log must remain populated");

    drop(admin_client);
    h_admin.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn trigger_body_enforces_closed_statement_list_while_direct_call_allows_ddl() {
    let server = TestServer::start().await;
    let pw = test_secret("trig");

    server
        .exec(&format!("CREATE USER trig_target WITH PASSWORD '{pw}'"))
        .await
        .unwrap();
    server
        .exec("CREATE COLLECTION trig_src (id TEXT PRIMARY KEY, val INT) WITH (engine='document_strict')")
        .await
        .unwrap();
    server
        .exec("CREATE COLLECTION trig_dml_log (id TEXT PRIMARY KEY, val INT) WITH (engine='document_strict')")
        .await
        .unwrap();

    // Disallowed DDL/DCL inside BEFORE trigger refuses the triggering INSERT with 42501.
    for (idx, body_stmt) in [
        "CREATE COLLECTION sneaky_from_trigger",
        "GRANT ROLE tenant_admin TO trig_target",
        "CONVERT COLLECTION trig_dml_log TO kv",
    ]
    .iter()
    .enumerate()
    {
        let trig_name = format!("bad_before_{idx}");
        server
            .exec(&format!(
                "CREATE TRIGGER {trig_name} BEFORE INSERT ON trig_src FOR EACH ROW \
                 BEGIN {body_stmt}; END"
            ))
            .await
            .unwrap();

        let (code, _) = err_sqlstate(
            &server.client,
            "INSERT INTO trig_src (id, val) VALUES ('r1', 1)",
        )
        .await;
        assert_eq!(
            code, "42501",
            "trigger executing '{body_stmt}' must fail with 42501"
        );
        server
            .exec(&format!("DROP TRIGGER {trig_name}"))
            .await
            .unwrap();
    }

    // Indirect DDL via CALL from inside a trigger body is also refused (42501).
    server
        .exec("CREATE PROCEDURE ddl_proc() AS BEGIN CREATE COLLECTION indirect_sneaky; END")
        .await
        .unwrap();
    server
        .exec(
            "CREATE TRIGGER call_ddl_trig BEFORE INSERT ON trig_src FOR EACH ROW \
             BEGIN CALL ddl_proc(); END",
        )
        .await
        .unwrap();
    let (code, _) = err_sqlstate(
        &server.client,
        "INSERT INTO trig_src (id, val) VALUES ('r2', 2)",
    )
    .await;
    assert_eq!(
        code, "42501",
        "indirect DDL via CALL in trigger body must fail with 42501"
    );
    server.exec("DROP TRIGGER call_ddl_trig").await.unwrap();

    // SYNC AFTER trigger also enforces the closed statement list with 42501.
    server
        .exec(
            "CREATE SYNC TRIGGER bad_sync AFTER INSERT ON trig_src FOR EACH ROW \
             BEGIN CREATE COLLECTION sync_sneaky; END",
        )
        .await
        .unwrap();
    let (code, _) = err_sqlstate(
        &server.client,
        "INSERT INTO trig_src (id, val) VALUES ('r3', 3)",
    )
    .await;
    assert_eq!(
        code, "42501",
        "SYNC AFTER trigger with disallowed DDL must fail with 42501"
    );
    server.exec("DROP TRIGGER bad_sync").await.unwrap();

    // Allowed DML inside a trigger succeeds.
    server
        .exec(
            "CREATE SYNC TRIGGER good_sync AFTER INSERT ON trig_src FOR EACH ROW \
             BEGIN INSERT INTO trig_dml_log (id, val) VALUES ('logged', NEW.val); END",
        )
        .await
        .unwrap();
    server
        .exec("INSERT INTO trig_src (id, val) VALUES ('ok1', 55)")
        .await
        .expect("allowed DML inside trigger body must succeed");
    let logged = server
        .query_text("SELECT val FROM trig_dml_log WHERE id = 'logged'")
        .await
        .unwrap();
    assert_eq!(logged, vec!["55"]);

    // None of the refused collections were created.
    for missing in ["sneaky_from_trigger", "indirect_sneaky", "sync_sneaky"] {
        server
            .expect_error(&format!("SELECT * FROM {missing}"), "does not exist")
            .await;
    }

    // Direct client CALL of the same DDL procedure is NOT blocked by the
    // server-run body closed allowlist.
    server
        .exec("CALL ddl_proc()")
        .await
        .expect("direct client CALL must still permit DDL");
    server
        .query_text("SELECT id FROM indirect_sneaky")
        .await
        .expect("direct client CALL must create collection");
}
