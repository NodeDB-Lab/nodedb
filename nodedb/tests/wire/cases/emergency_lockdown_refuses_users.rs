// SPDX-License-Identifier: BUSL-1.1

//! `EMERGENCY LOCKDOWN` refuses every request of a user that is not a
//! superuser, on a connection that was open before the lockdown, until
//! `EMERGENCY UNLOCK`. A superuser keeps working.

use crate::harness::TestServer;

const PASSWORD: &str = "Pw0rd-Pw0rd-1";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lockdown_refuses_a_user_and_an_unlock_restores_it() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION lock_t (id INT PRIMARY KEY, n INT)",
        "INSERT INTO lock_t (id, n) VALUES (1, 10)",
        &format!("CREATE USER lock_user PASSWORD '{PASSWORD}'"),
        "GRANT ROLE readwrite TO lock_user",
        &format!("CREATE USER lock_admin PASSWORD '{PASSWORD}' ROLE superuser"),
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    let (user, handle) = server
        .connect_as("lock_user", PASSWORD)
        .await
        .expect("connect before the lockdown");
    user.simple_query("SELECT n FROM lock_t")
        .await
        .expect("a user reads before the lockdown");

    // A lockdown takes two administrators. The first request waits for the
    // second, and a different superuser completes it.
    let waiting = server
        .exec("EMERGENCY LOCKDOWN REASON 'drill'")
        .await
        .expect_err("the first administrator waits for a second");
    assert!(waiting.contains("two-party"), "{waiting}");
    let (admin, admin_handle) = server
        .connect_as("lock_admin", PASSWORD)
        .await
        .expect("connect the second administrator");
    admin
        .simple_query("EMERGENCY LOCKDOWN REASON 'drill'")
        .await
        .expect("the second administrator starts the lockdown");

    let refused = user
        .simple_query("SELECT n FROM lock_t")
        .await
        .expect_err("a user on an open connection is refused");
    assert!(
        db_message(&refused).contains("emergency lockdown"),
        "{}",
        db_message(&refused)
    );
    let refused = user
        .simple_query("INSERT INTO lock_t (id, n) VALUES (2, 20)")
        .await
        .expect_err("a user write is refused");
    assert!(
        db_message(&refused).contains("emergency lockdown"),
        "{}",
        db_message(&refused)
    );

    let rows = server
        .query_rows("SELECT n FROM lock_t ORDER BY id")
        .await
        .expect("a superuser still reads");
    assert_eq!(rows, [["10"]], "the refused write changed nothing");

    admin
        .simple_query("EMERGENCY UNLOCK")
        .await
        .expect("a superuser lifts the lockdown");
    user.simple_query("SELECT n FROM lock_t")
        .await
        .expect("a user reads after the unlock");
    handle.abort();
    admin_handle.abort();
}

/// The server message of a refused statement. `Error::to_string()` only says
/// "db error".
fn db_message(e: &tokio_postgres::Error) -> String {
    match e.as_db_error() {
        Some(db) => db.message().to_string(),
        None => e.to_string(),
    }
}
