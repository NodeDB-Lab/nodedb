// SPDX-License-Identifier: BUSL-1.1

//! Per-tenant memory quota enforcement on KV collection creation and writes.
//!
//! - A tenant with `max_memory_bytes = 56 KiB` can create and populate only as
//!   many KV hash tables as fit in its quota; subsequent new tables are refused
//!   with SQLSTATE `53200` (backpressure) before allocating.
//! - Another tenant is unaffected by the first tenant's exhaustion.
//! - Dropping and purging the first tenant's KV collections releases its memory
//!   so it can create and insert into a new KV collection again.

use std::time::{Duration, Instant};

use crate::harness::TestServer;

/// Room for two empty tables of 256 slots, not for six.
const TENANT_A_LIMIT_BYTES: usize = 56 * 1024;
const PURGE_WAIT: Duration = Duration::from_secs(45);

fn is_backpressure_53200(err: &tokio_postgres::Error) -> bool {
    err.as_db_error()
        .is_some_and(|db_err| db_err.code().code() == "53200")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_tenant_memory_quota_isolates_tenants_and_recovers_after_purge() {
    let server = TestServer::start().await;
    let pw_a = "kv-quota-ua-secret";
    let pw_b = "kv-quota-ub-secret";

    server
        .exec("CREATE TENANT ta ID 2")
        .await
        .expect("create tenant ta");
    server
        .exec("CREATE TENANT tb ID 3")
        .await
        .expect("create tenant tb");
    server
        .exec(&format!(
            "CREATE USER ua WITH PASSWORD '{pw_a}' ROLE readwrite TENANT 2"
        ))
        .await
        .expect("create user ua");
    server
        .exec(&format!(
            "CREATE USER ub WITH PASSWORD '{pw_b}' ROLE readwrite TENANT 3"
        ))
        .await
        .expect("create user ub");
    server
        .exec(&format!(
            "ALTER TENANT ta IN DATABASE default SET QUOTA (max_memory_bytes = {TENANT_A_LIMIT_BYTES})"
        ))
        .await
        .expect("set ta memory quota");

    let (ua, h_ua) = server.connect_as("ua", pw_a).await.expect("connect as ua");
    let (ub, h_ub) = server.connect_as("ub", pw_b).await.expect("connect as ub");

    let mut created_a = Vec::new();
    let mut rejected_a = 0usize;

    for i in 1..=6 {
        let name = format!("kv_{i:02}");
        ua.batch_execute(&format!(
            "CREATE COLLECTION {name} (k TEXT PRIMARY KEY, v TEXT) WITH (engine='kv')"
        ))
        .await
        .unwrap_or_else(|e| panic!("ua create {name}: {e}"));

        match ua
            .execute(
                &format!("INSERT INTO {name} (k, v) VALUES ('k1', 'v1')"),
                &[],
            )
            .await
        {
            Ok(_) => created_a.push(name),
            Err(err) if is_backpressure_53200(&err) => {
                rejected_a += 1;
            }
            Err(err) => panic!("unexpected error inserting into {name}: {err}"),
        }
    }

    assert!(
        !created_a.is_empty(),
        "expected at least one KV collection to fit in ta's quota"
    );
    assert!(
        rejected_a > 0,
        "expected at least one KV collection insert to be rejected past ta's quota (created: {created_a:?})"
    );

    // Tenant tb is unaffected by ta's quota exhaustion.
    ub.batch_execute("CREATE COLLECTION kvb (k TEXT PRIMARY KEY, v TEXT) WITH (engine='kv')")
        .await
        .expect("ub create kvb");
    ub.execute("INSERT INTO kvb (k, v) VALUES ('k1', 'v1')", &[])
        .await
        .expect("ub insert into kvb must succeed while ta is over quota");

    // Tenant admin in ta drops and purges ta's collections so its memory frees.
    let pw_admin = "TaAdminPass!123";
    server
        .exec(&format!(
            "CREATE USER ta_purger WITH PASSWORD '{pw_admin}' ROLE tenant_admin TENANT 'ta'"
        ))
        .await
        .expect("create user ta_purger");
    let (ta_admin, h_admin) = server
        .connect_as("ta_purger", pw_admin)
        .await
        .expect("connect as ta_purger");
    for name in &created_a {
        ta_admin
            .batch_execute(&format!("DROP COLLECTION {name} PURGE"))
            .await
            .unwrap_or_else(|e| panic!("drop purge {name}: {e:?}"));
    }
    drop(ta_admin);
    let _ = h_admin.await;

    // Retry insert into a new KV collection as ua until purge finishes freeing memory.
    ua.batch_execute("CREATE COLLECTION kv_after (k TEXT PRIMARY KEY, v TEXT) WITH (engine='kv')")
        .await
        .expect("ua create kv_after");

    let deadline = Instant::now() + PURGE_WAIT;
    loop {
        match ua
            .execute("INSERT INTO kv_after (k, v) VALUES ('k1', 'v1')", &[])
            .await
        {
            Ok(_) => break,
            Err(err) if is_backpressure_53200(&err) && Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Err(err) => panic!("ua insert into kv_after failed after purge: {err}"),
        }
    }

    drop(ua);
    drop(ub);
    let _ = h_ua.await;
    let _ = h_ub.await;
}
