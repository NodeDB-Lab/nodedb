// SPDX-License-Identifier: BUSL-1.1

//! A statement behind two-party approval names both approvers in its audit
//! record, and a refused `DROP TENANT` keeps its approval.

use nodedb::control::security::audit::AuditEvent;
use nodedb_test_support::pgwire_harness::TestServer;

use super::audit_intent_refusal::{exec, intent_rows};

fn runtime_password() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::from(d.subsec_nanos()));
    let seed = nanos ^ (u64::from(std::process::id()) << 24);
    (0..16u32)
        .map(|i| char::from(b'a' + ((seed >> (i * 3)) & 15) as u8))
        .collect()
}

async fn second_superuser(
    server: &TestServer,
) -> (tokio_postgres::Client, tokio::task::JoinHandle<()>) {
    let password = runtime_password();
    exec(
        server,
        &format!("CREATE USER su2 WITH PASSWORD '{password}' ROLE SUPERUSER"),
    )
    .await;
    server
        .connect_as("su2", &password)
        .await
        .expect("connect as su2")
}

fn rows_holding(server: &TestServer, event: AuditEvent, needle: &str) -> usize {
    server
        .shared
        .recent_audit_entries(usize::MAX, |entry| {
            entry.event == event && entry.detail.contains(needle)
        })
        .expect("read the audit log")
        .len()
}

/// Both approvers of `IMPERSONATE AUTH USER` appear in its intent and action records.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_impersonation_records_both_approvers() {
    let server = TestServer::start().await;
    let (su2, handle) = second_superuser(&server).await;

    server
        .exec("IMPERSONATE AUTH USER 'bob'")
        .await
        .expect_err("the first approval waits");
    su2.simple_query("IMPERSONATE AUTH USER 'bob'")
        .await
        .expect("the second approval starts it");

    assert_eq!(intent_rows(&server, "su2,nodedb impersonating bob"), 1);
    assert_eq!(
        rows_holding(
            &server,
            AuditEvent::AdminAction,
            "su2,nodedb impersonating bob"
        ),
        1
    );
    handle.abort();
}

/// Both approvers of `DROP TENANT` appear in its audit record.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tenant_drop_records_both_approvers() {
    let server = TestServer::start().await;
    let (su2, handle) = second_superuser(&server).await;
    exec(&server, "CREATE TENANT approved_t ID 910").await;

    server
        .exec("DROP TENANT approved_t")
        .await
        .expect_err("the first approval waits");
    su2.simple_query("DROP TENANT approved_t")
        .await
        .expect("the second approval drops it");

    assert_eq!(
        rows_holding(&server, AuditEvent::TenantDeleted, "su2,nodedb"),
        1
    );
    handle.abort();
}

/// A drop refused for a member user asks for no approval and consumes none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_tenant_drop_keeps_its_approval() {
    let server = TestServer::start().await;
    let (su2, handle) = second_superuser(&server).await;
    exec(&server, "CREATE TENANT held_t ID 911").await;
    let member_password = runtime_password();
    exec(
        &server,
        &format!("CREATE USER held_member PASSWORD '{member_password}' TENANT held_t"),
    )
    .await;

    let refused = server
        .exec("DROP TENANT held_t")
        .await
        .expect_err("a member user refuses the drop");
    assert!(refused.contains("still belong"), "{refused}");
    let refused = su2
        .simple_query("DROP TENANT held_t")
        .await
        .expect_err("the second admin is refused the same way");
    assert!(
        refused
            .as_db_error()
            .is_some_and(|e| e.message().contains("still belong")),
        "{refused}"
    );

    exec(&server, "DROP USER held_member").await;
    let waiting = server
        .exec("DROP TENANT held_t")
        .await
        .expect_err("the drop starts a fresh approval");
    assert!(waiting.contains("42000"), "{waiting}");
    su2.simple_query("DROP TENANT held_t")
        .await
        .expect("the second approval drops it");
    handle.abort();
}

/// An approval that waits before a member user joins the tenant survives a
/// second admin's refused attempt, and that admin's next attempt completes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pending_tenant_drop_approval_survives_a_refused_second_attempt() {
    let server = TestServer::start().await;
    let (su2, handle) = second_superuser(&server).await;
    exec(&server, "CREATE TENANT pending_t ID 912").await;

    let waiting = server
        .exec("DROP TENANT pending_t")
        .await
        .expect_err("the first approval waits");
    assert!(waiting.contains("42000"), "{waiting}");

    let member_password = runtime_password();
    exec(
        &server,
        &format!("CREATE USER pending_member PASSWORD '{member_password}' TENANT pending_t"),
    )
    .await;
    let refused = su2
        .simple_query("DROP TENANT pending_t")
        .await
        .expect_err("a member user refuses the drop");
    assert!(
        refused
            .as_db_error()
            .is_some_and(|e| e.message().contains("still belong")),
        "{refused}"
    );

    exec(&server, "DROP USER pending_member").await;
    su2.simple_query("DROP TENANT pending_t")
        .await
        .expect("the preserved first approval completes with the second admin's attempt");
    assert_eq!(
        rows_holding(&server, AuditEvent::TenantDeleted, "su2,nodedb"),
        1
    );
    handle.abort();
}
