// SPDX-License-Identifier: BUSL-1.1

//! Wire tests verifying `GRANT` and `REVOKE ... ON DATABASE` require
//! `DatabaseOwner(db)`, `ClusterAdmin`, or `Superuser`, and refuse
//! foreign-tenant grantees (`42704`) and superuser targets (`42501`) for
//! non-superusers.

use crate::harness::TestServer;

fn test_credential(label: &str) -> String {
    format!("{label}-{}-k9", std::process::id())
}

async fn err_sqlstate(client: &tokio_postgres::Client, sql: &str) -> String {
    let Err(err) = client.simple_query(sql).await else {
        panic!("expected SQL error for: {sql}");
    };
    err.as_db_error()
        .map(|db| db.code().code().to_string())
        .unwrap_or_else(|| panic!("expected DbError SQLSTATE for '{sql}', got: {err:?}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grant_and_revoke_on_database_refuse_other_tenant_and_superuser_for_tenant_admin() {
    let server = TestServer::start().await;
    let ta_cred = test_credential("dbg_ta");
    let local_cred = test_credential("dbg_local");
    let foreign_cred = test_credential("dbg_foreign");
    let su_cred = test_credential("dbg_su");

    server.exec("CREATE DATABASE dbg_scope_db").await.unwrap();
    server.exec("CREATE TENANT dbg_alpha ID 2").await.unwrap();
    server.exec("CREATE TENANT dbg_beta ID 3").await.unwrap();

    server
        .exec(&format!(
            "CREATE USER dbg_admin_a WITH PASSWORD '{ta_cred}' ROLE tenant_admin TENANT 2"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE USER dbg_local_a WITH PASSWORD '{local_cred}' ROLE readwrite TENANT 2"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE USER dbg_su_a WITH PASSWORD '{su_cred}' ROLE superuser TENANT 2"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE USER dbg_user_b WITH PASSWORD '{foreign_cred}' ROLE readonly TENANT 3"
        ))
        .await
        .unwrap();

    let (admin_a, h_admin) = server.connect_as("dbg_admin_a", &ta_cred).await.unwrap();

    // Bare tenant_admin (not database_owner / cluster_admin) cannot grant on a database.
    assert_eq!(
        err_sqlstate(
            &admin_a,
            "GRANT ALL ON DATABASE dbg_scope_db TO dbg_local_a"
        )
        .await,
        "42501"
    );
    drop(admin_a);
    h_admin.abort();

    // Database privilege grants (`GRANT ALL ON DATABASE`) grant database access,
    // not ownership, so dbg_admin_a still cannot delegate grants to others.
    server
        .exec("GRANT ALL ON DATABASE dbg_scope_db TO dbg_admin_a")
        .await
        .unwrap();
    let (admin_a, h_admin) = server.connect_as("dbg_admin_a", &ta_cred).await.unwrap();
    assert_eq!(
        err_sqlstate(
            &admin_a,
            "GRANT ALL ON DATABASE dbg_scope_db TO dbg_local_a"
        )
        .await,
        "42501"
    );
    drop(admin_a);
    h_admin.abort();

    // Promote dbg_admin_a to cluster_admin (non-superuser, tenant 2) so
    // require_database_owner_or_higher passes; reconnect to load the new role.
    server
        .exec("GRANT ROLE cluster_admin TO dbg_admin_a")
        .await
        .unwrap();
    let (admin_a, h_admin) = server.connect_as("dbg_admin_a", &ta_cred).await.unwrap();

    for sql in [
        "GRANT ALL ON DATABASE dbg_scope_db TO dbg_user_b",
        "GRANT SELECT ON DATABASE dbg_scope_db TO dbg_user_b",
        "REVOKE ALL ON DATABASE dbg_scope_db FROM dbg_user_b",
    ] {
        assert_eq!(err_sqlstate(&admin_a, sql).await, "42704", "{sql}");
    }

    for sql in [
        "GRANT ALL ON DATABASE dbg_scope_db TO dbg_su_a",
        "REVOKE ALL ON DATABASE dbg_scope_db FROM dbg_su_a",
    ] {
        assert_eq!(err_sqlstate(&admin_a, sql).await, "42501", "{sql}");
    }

    admin_a
        .simple_query("GRANT ALL ON DATABASE dbg_scope_db TO dbg_local_a")
        .await
        .unwrap();
    admin_a
        .simple_query("REVOKE ALL ON DATABASE dbg_scope_db FROM dbg_local_a")
        .await
        .unwrap();

    drop(admin_a);
    h_admin.abort();

    // Superuser may grant/revoke database privileges across tenants.
    server
        .exec("GRANT ALL ON DATABASE dbg_scope_db TO dbg_user_b")
        .await
        .unwrap();
    server
        .exec("REVOKE ALL ON DATABASE dbg_scope_db FROM dbg_user_b")
        .await
        .unwrap();
}
