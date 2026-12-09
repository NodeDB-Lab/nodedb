// SPDX-License-Identifier: BUSL-1.1

//! `IF EXISTS` and `IF NOT EXISTS` act on the object they name, whether or not
//! the object exists.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drop_alert_if_exists_drops_an_alert_that_exists() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION ife_metrics (ts TIMESTAMP TIME_KEY, d TEXT, t FLOAT) \
             WITH (engine='timeseries')",
        )
        .await
        .expect("create collection");
    server
        .exec(
            "CREATE ALERT ife_a ON ife_metrics CONDITION avg(t) > 90 GROUP BY d \
             WINDOW '5 minutes'",
        )
        .await
        .expect("create alert");

    server
        .exec("DROP ALERT IF EXISTS ife_a")
        .await
        .expect("drop an existing alert with IF EXISTS");
    let alerts = server.query_rows("SHOW ALERTS").await.expect("show alerts");
    assert!(
        alerts.iter().all(|row| row[0] != "ife_a"),
        "the alert is gone: {alerts:?}"
    );
    server
        .exec("DROP ALERT IF EXISTS ife_a")
        .await
        .expect("a second drop with IF EXISTS is a no-op");
    assert!(server.exec("DROP ALERT ife_a").await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_sequence_if_not_exists_creates_a_missing_sequence() {
    let server = TestServer::start().await;
    server
        .exec("CREATE SEQUENCE IF NOT EXISTS ife_seq")
        .await
        .expect("create a missing sequence with IF NOT EXISTS");
    let next = server
        .query_rows("SELECT nextval('ife_seq')")
        .await
        .expect("the sequence exists");
    assert_eq!(next, [["1"]]);
    server
        .exec("CREATE SEQUENCE IF NOT EXISTS ife_seq")
        .await
        .expect("a second create with IF NOT EXISTS is a no-op");
    assert!(server.exec("CREATE SEQUENCE ife_seq").await.is_err());
}

/// A caller who may not drop alerts is refused whether or not the alert exists,
/// so `IF EXISTS` never discloses which alert names are present.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drop_alert_if_exists_refuses_a_non_admin_for_a_missing_alert() {
    let server = TestServer::start().await;
    let cred = format!("ife-rw-{}-v1", std::process::id());
    server
        .exec(&format!(
            "CREATE USER ife_rw WITH PASSWORD '{cred}' ROLE readwrite"
        ))
        .await
        .expect("create user");
    let (client, _handle) = server.connect_as("ife_rw", &cred).await.expect("connect");

    let Err(err) = client
        .simple_query("DROP ALERT IF EXISTS ife_missing")
        .await
    else {
        panic!("a non-admin dropping a missing alert with IF EXISTS must be refused");
    };
    assert_eq!(
        err.as_db_error().map(|db| db.code().code().to_string()),
        Some("42501".to_string()),
        "{err:?}"
    );
}
