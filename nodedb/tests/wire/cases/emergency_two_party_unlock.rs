// SPDX-License-Identifier: BUSL-1.1

//! Two-party approval for `EMERGENCY UNLOCK`, and approval bound to the
//! statement both superusers run.
//!
//! `two_party_require_for` lists `EMERGENCY UNLOCK` here, so an unlock waits
//! for a second superuser as a lockdown does. A second approval of a lockdown
//! with another reason or mode is a new first approval, not a second.

use crate::harness::TestServer;

const PASSWORD: &str = "Pw0rd-Pw0rd-1";
const TWO_PARTY: &str = "two_party_require_for = [\"EMERGENCY LOCKDOWN\", \"EMERGENCY UNLOCK\"]\n";

async fn second_superuser(
    server: &TestServer,
) -> (tokio_postgres::Client, tokio::task::JoinHandle<()>) {
    server
        .exec(&format!(
            "CREATE USER tp_b PASSWORD '{PASSWORD}' ROLE superuser"
        ))
        .await
        .expect("create tp_b");
    let (client, handle) = server
        .connect_as("tp_b", PASSWORD)
        .await
        .expect("connect tp_b");
    (client, handle)
}

fn message(error: tokio_postgres::Error) -> String {
    error
        .as_db_error()
        .map_or_else(|| error.to_string(), |db| db.message().to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_listed_unlock_waits_for_a_second_superuser() {
    let server = TestServer::start_with_emergency(TWO_PARTY).await;
    let (b, handle) = second_superuser(&server).await;

    let waiting = server
        .exec("EMERGENCY LOCKDOWN REASON 'incident' TRANSIENT")
        .await
        .expect_err("the first lockdown approval waits");
    assert!(waiting.contains("two-party"), "{waiting}");
    b.simple_query("EMERGENCY LOCKDOWN REASON 'incident' TRANSIENT")
        .await
        .expect("the second approval locks the node");

    let waiting = server
        .exec("EMERGENCY UNLOCK")
        .await
        .expect_err("the first unlock approval waits");
    assert!(waiting.contains("two-party"), "{waiting}");
    b.simple_query("EMERGENCY UNLOCK")
        .await
        .expect("the second approval unlocks the node");
    handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_approval_of_another_lockdown_does_not_count() {
    let server = TestServer::start_with_emergency(TWO_PARTY).await;
    let (b, handle) = second_superuser(&server).await;

    let waiting = server
        .exec("EMERGENCY LOCKDOWN REASON 'one' TRANSIENT")
        .await
        .expect_err("the first approval waits");
    assert!(waiting.contains("two-party"), "{waiting}");
    let other_reason = message(
        b.simple_query("EMERGENCY LOCKDOWN REASON 'two' TRANSIENT")
            .await
            .expect_err("another reason is a new first approval"),
    );
    assert!(other_reason.contains("two-party"), "{other_reason}");
    let other_case = message(
        b.simple_query("EMERGENCY LOCKDOWN REASON 'ONE' TRANSIENT")
            .await
            .expect_err("a reason in another case is a new first approval"),
    );
    assert!(other_case.contains("two-party"), "{other_case}");
    let other_mode = message(
        b.simple_query("EMERGENCY LOCKDOWN REASON 'one' PERSIST")
            .await
            .expect_err("another mode is a new first approval"),
    );
    assert!(other_mode.contains("two-party"), "{other_mode}");
    handle.abort();
}
