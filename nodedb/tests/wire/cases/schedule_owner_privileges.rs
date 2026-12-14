// SPDX-License-Identifier: BUSL-1.1

//! Scheduled jobs execute with their owner's live privileges:
//! - A `tenant_admin` owner respects RLS policies on source collections.
//! - A superuser owner retains superuser authority and reads all rows.
//! - Demoting a `tenant_admin` owner to `readonly` fails closed on the next
//!   execution with permission denied and copies zero rows.

use std::time::{Duration, Instant};

use crate::harness::TestServer;

const PASSWORD: &str = "sched-owner-privs-secret";
const POLL_INTERVAL: Duration = Duration::from_millis(100);
const WAIT_DEADLINE: Duration = Duration::from_secs(20);

async fn wait_for_history(
    server: &TestServer,
    schedule: &str,
    expected_success: &str,
) -> Vec<std::collections::HashMap<String, String>> {
    let deadline = Instant::now() + WAIT_DEADLINE;
    let sql = format!("SHOW SCHEDULE HISTORY {schedule}");
    loop {
        let rows = server
            .query_named_rows(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        if rows
            .iter()
            .any(|row| row.get("success").map(String::as_str) == Some(expected_success))
        {
            return rows;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for '{schedule}' history row with success={expected_success}: {rows:?}"
        );
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schedule_runs_with_owner_live_privileges_and_fails_closed_after_demotion() {
    let server = TestServer::start().await;

    server.create_user("tadm", PASSWORD, "tenant_admin").await;
    server
        .exec(
            "CREATE COLLECTION secret (id TEXT PRIMARY KEY, owner TEXT, val TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .unwrap();
    server
        .exec(
            "CREATE COLLECTION copied (id TEXT PRIMARY KEY, val TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .unwrap();
    server
        .exec(
            "CREATE COLLECTION su_copied (id TEXT PRIMARY KEY, val TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .unwrap();
    server
        .exec("CREATE RLS POLICY secret_owner ON secret FOR READ USING (owner = $auth.username)")
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO secret (id, owner, val) VALUES \
             ('r1', 'tadm', 'visible-to-tadm'), \
             ('r2', 'other', 'hidden-from-tadm')",
        )
        .await
        .unwrap();

    // Create a schedule owned by `tadm` (`tenant_admin`, not superuser).
    let (tadm_client, tadm_handle) = server.connect_as("tadm", PASSWORD).await.unwrap();
    tadm_client
        .simple_query(
            "CREATE SCHEDULE tadm_copy CRON '* * * * *' AS \
             BEGIN INSERT INTO copied (id, val) SELECT id, val FROM secret; END",
        )
        .await
        .expect("tenant_admin may create schedule");
    drop(tadm_client);
    tadm_handle.abort();

    // Create an identical schedule owned by the superuser.
    server
        .exec(
            "CREATE SCHEDULE su_copy CRON '* * * * *' AS \
             BEGIN INSERT INTO su_copied (id, val) SELECT id, val FROM secret; END",
        )
        .await
        .unwrap();

    wait_for_history(&server, "tadm_copy", "true").await;
    wait_for_history(&server, "su_copy", "true").await;

    let tadm_rows = server
        .query_rows("SELECT id, val FROM copied ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        tadm_rows,
        vec![vec!["r1".to_string(), "visible-to-tadm".to_string()]],
        "tenant_admin schedule must respect RLS and copy only its visible row"
    );

    let su_rows = server
        .query_rows("SELECT id, val FROM su_copied ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        su_rows,
        vec![
            vec!["r1".to_string(), "visible-to-tadm".to_string()],
            vec!["r2".to_string(), "hidden-from-tadm".to_string()],
        ],
        "superuser schedule must retain superuser visibility across all rows"
    );

    // Demote `tadm` to `readonly`, clear `copied`, and restart so the next
    // tick runs immediately without waiting for the next wall-clock minute.
    server.exec("DROP SCHEDULE su_copy").await.unwrap();
    server.exec("DELETE FROM copied").await.unwrap();
    server
        .exec("REVOKE ROLE tenant_admin FROM tadm")
        .await
        .unwrap();
    server.exec("GRANT ROLE readonly TO tadm").await.unwrap();

    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path(dir).await;

    let history = wait_for_history(&server, "tadm_copy", "false").await;
    let failed_run = history
        .iter()
        .find(|row| row.get("success").map(String::as_str) == Some("false"))
        .expect("expected failed schedule run after demotion");
    let error_msg = failed_run.get("error").map(String::as_str).unwrap_or("");
    assert!(
        error_msg.contains("lacks superuser or tenant_admin role")
            || error_msg.contains("authorization denied"),
        "expected permission denial in schedule history, got: {error_msg}"
    );

    let schedules = server.query_named_rows("SHOW SCHEDULES").await.unwrap();
    let tadm_sched = schedules
        .iter()
        .find(|row| row.get("name").map(String::as_str) == Some("tadm_copy"))
        .expect("tadm_copy must still appear in SHOW SCHEDULES");
    let last_status = tadm_sched
        .get("last_status")
        .map(String::as_str)
        .unwrap_or("");
    assert!(
        last_status.starts_with("error:"),
        "expected last_status error after demotion, got: {last_status}"
    );

    let copied_after = server.query_rows("SELECT id FROM copied").await.unwrap();
    assert!(
        copied_after.is_empty(),
        "demoted owner's schedule must copy zero rows: {copied_after:?}"
    );
}
