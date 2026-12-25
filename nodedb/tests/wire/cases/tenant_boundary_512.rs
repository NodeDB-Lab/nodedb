// SPDX-License-Identifier: BUSL-1.1

//! End-to-end pgwire tests for tenant and role boundary enforcement across:
//! - Gateway SQL plan cache isolation
//! - User/role privilege escalation & cross-tenant DDL isolation
//! - `LIST AUTH KEYS`, `SHOW SCOPE GRANTS`, `SHOW QUOTA`, `SHOW USAGE`,
//!   `SHOW ORGS`, `SHOW MEMBERS`, and `REQUEUE TRIGGER DLQ`
//! - Cross-tenant `BACKUP TENANT` / `tenant_restore` refusal

use bytes::Bytes;

use super::backup_support::drain_backup;
use crate::harness::TestServer;

const PW: &str = "Strong-Password-123!";

async fn rows_joined(client: &tokio_postgres::Client, sql: &str) -> Vec<String> {
    let msgs = client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut rows = Vec::new();
    for msg in msgs {
        if let tokio_postgres::SimpleQueryMessage::Row(row) = msg {
            let mut joined = String::new();
            for i in 0..row.len() {
                if i > 0 {
                    joined.push('\t');
                }
                joined.push_str(row.get(i).unwrap_or(""));
            }
            rows.push(joined);
        }
    }
    rows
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
async fn gateway_plan_cache_isolates_identical_sql_across_tenants() {
    let server = TestServer::start().await;
    server.exec("CREATE TENANT alpha ID 2").await.unwrap();
    server.exec("CREATE TENANT beta ID 3").await.unwrap();
    server
        .exec(&format!(
            "CREATE USER pc_alpha WITH PASSWORD '{PW}' ROLE readwrite TENANT 2"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE USER pc_beta WITH PASSWORD '{PW}' ROLE readwrite TENANT 3"
        ))
        .await
        .unwrap();

    let (alpha, h_alpha) = server.connect_as("pc_alpha", PW).await.unwrap();
    let (beta, h_beta) = server.connect_as("pc_beta", PW).await.unwrap();

    let create_sql = "CREATE COLLECTION items (id TEXT PRIMARY KEY, val TEXT NOT NULL) WITH (engine='document_strict')";
    alpha.simple_query(create_sql).await.unwrap();
    beta.simple_query(create_sql).await.unwrap();

    alpha
        .simple_query("INSERT INTO items (id, val) VALUES ('1', 'from_alpha')")
        .await
        .unwrap();
    beta.simple_query("INSERT INTO items (id, val) VALUES ('1', 'from_beta')")
        .await
        .unwrap();

    let sql = "SELECT val FROM items WHERE id = '1'";
    assert_eq!(rows_joined(&alpha, sql).await, vec!["from_alpha"]);
    assert_eq!(rows_joined(&alpha, sql).await, vec!["from_alpha"]);
    assert_eq!(rows_joined(&beta, sql).await, vec!["from_beta"]);
    assert_eq!(rows_joined(&beta, sql).await, vec!["from_beta"]);
    assert_eq!(rows_joined(&alpha, sql).await, vec!["from_alpha"]);

    // Prepared statement path hits the same gateway plan cache as simple queries.
    let stmt_alpha = alpha.prepare(sql).await.unwrap();
    let stmt_beta = beta.prepare(sql).await.unwrap();
    let r_alpha: String = alpha.query_one(&stmt_alpha, &[]).await.unwrap().get(0);
    let r_beta: String = beta.query_one(&stmt_beta, &[]).await.unwrap().get(0);
    assert_eq!(r_alpha, "from_alpha");
    assert_eq!(r_beta, "from_beta");

    drop(alpha);
    drop(beta);
    h_alpha.abort();
    h_beta.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ddl_enforces_superuser_and_tenant_boundaries() {
    let server = TestServer::start().await;
    server.exec("CREATE TENANT alpha ID 2").await.unwrap();
    server.exec("CREATE TENANT beta ID 3").await.unwrap();

    server
        .exec(&format!(
            "CREATE USER admin_alpha WITH PASSWORD '{PW}' ROLE tenant_admin TENANT 2"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE USER rw_alpha WITH PASSWORD '{PW}' ROLE readwrite TENANT 2"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE USER u_beta WITH PASSWORD '{PW}' ROLE readonly TENANT 3"
        ))
        .await
        .unwrap();

    server
        .exec("CREATE ORG 'org_alpha' IN TENANT 2")
        .await
        .unwrap();
    server
        .exec("CREATE ORG 'org_beta' IN TENANT 3")
        .await
        .unwrap();
    // A second create refuses, and leaves the org in its tenant.
    assert_eq!(
        err_sqlstate(&server.client, "CREATE ORG 'org_alpha' IN TENANT 3").await,
        "23505"
    );
    server
        .exec("GRANT SCOPE 's_alpha:all' TO ORG 'org_alpha'")
        .await
        .unwrap();
    server
        .exec("GRANT SCOPE 's_beta:all' TO ORG 'org_beta'")
        .await
        .unwrap();
    server
        .exec(
            "DEFINE QUOTA ON SCOPE 's_alpha:all' MAX 5000 TOKENS PER 3600 SECONDS ENFORCEMENT HARD",
        )
        .await
        .unwrap();

    // Seed tenant-scoped custom roles, role scope grants, and auth API keys.
    server.exec("SET TENANT = 'alpha'").await.unwrap();
    server.exec("CREATE ROLE r_alpha").await.unwrap();
    server
        .exec("GRANT SCOPE 'r_alpha:read' TO ROLE 'r_alpha'")
        .await
        .unwrap();
    server
        .exec("CREATE AUTH KEY FOR AUTH USER 'au_alpha' WITH SCOPES 'read'")
        .await
        .unwrap();

    server.exec("SET TENANT = 'beta'").await.unwrap();
    server.exec("CREATE ROLE r_beta").await.unwrap();
    server
        .exec("GRANT SCOPE 'r_beta:read' TO ROLE 'r_beta'")
        .await
        .unwrap();
    server
        .exec("CREATE AUTH KEY FOR AUTH USER 'au_beta' WITH SCOPES 'write'")
        .await
        .unwrap();
    server.exec("RESET TENANT").await.unwrap();

    let (admin, h_admin) = server.connect_as("admin_alpha", PW).await.unwrap();
    let (rw, h_rw) = server.connect_as("rw_alpha", PW).await.unwrap();

    // CREATE / ALTER USER & ROLE cannot escalate to superuser (even uppercase).
    for sql in [
        &format!("CREATE USER su_bad WITH PASSWORD '{PW}' ROLE superuser"),
        &format!("CREATE USER su_bad2 WITH PASSWORD '{PW}' ROLE SUPERUSER"),
        "ALTER USER rw_alpha SET ROLE superuser",
        "ALTER USER rw_alpha SET ROLE SUPERUSER",
        "CREATE ROLE bad_child INHERIT superuser",
        "CREATE ROLE bad_child2 INHERIT SUPERUSER",
        "ALTER ROLE r_alpha SET INHERIT superuser",
        "GRANT superuser TO rw_alpha",
    ] {
        assert_eq!(err_sqlstate(&admin, sql).await, "42501", "{sql}");
    }

    // Foreign-tenant users & roles stay invisible (42704).
    for sql in [
        &format!("ALTER USER u_beta SET PASSWORD '{PW}'"),
        "ALTER USER u_beta SET ROLE readwrite",
        "DROP USER u_beta",
        "ALTER ROLE r_beta SET INHERIT readwrite",
        "DROP ROLE r_beta",
        "GRANT readwrite TO u_beta",
        "GRANT r_beta TO rw_alpha",
        "SHOW MEMBERS OF ORG 'org_beta'",
        "SHOW QUOTA FOR ORG 'org_beta'",
        "SHOW USAGE FOR ORG 'org_beta'",
    ] {
        assert_eq!(err_sqlstate(&admin, sql).await, "42704", "{sql}");
    }

    // LIST AUTH KEYS is filtered to tenant 2 only.
    let auth_keys = rows_joined(&admin, "LIST AUTH KEYS").await;
    assert_eq!(
        auth_keys.len(),
        1,
        "expected only tenant 2 auth key: {auth_keys:?}"
    );
    assert!(
        auth_keys[0].contains("\tread\t"),
        "missing own-tenant auth key: {auth_keys:?}"
    );
    assert!(
        !auth_keys.iter().any(|r| r.contains("\twrite\t")),
        "leaked foreign auth key: {auth_keys:?}"
    );
    assert!(
        rows_joined(&admin, "LIST AUTH KEYS FOR AUTH USER 'au_beta'")
            .await
            .is_empty()
    );
    assert_eq!(err_sqlstate(&rw, "LIST AUTH KEYS").await, "42501");
    assert_eq!(
        err_sqlstate(&rw, "LIST AUTH KEYS FOR AUTH USER 'au_alpha'").await,
        "42501"
    );

    // SHOW ORGS & SHOW SCOPE GRANTS filter out tenant 3.
    let orgs = rows_joined(&admin, "SHOW ORGS").await;
    assert!(orgs.iter().any(|r| r.contains("org_alpha")));
    assert!(!orgs.iter().any(|r| r.contains("org_beta")));

    let grants = rows_joined(&admin, "SHOW SCOPE GRANTS").await;
    assert!(
        grants.iter().any(|r| r.contains("org_alpha"))
            && grants.iter().any(|r| r.contains("r_alpha")),
        "own-tenant org/role grants missing: {grants:?}"
    );
    assert!(
        !grants.iter().any(|r| r.contains("org_beta"))
            && !grants.iter().any(|r| r.contains("r_beta")),
        "foreign org/role grants leaked: {grants:?}"
    );

    // SHOW QUOTA honors org_filter and enforces member/admin bounds.
    let admin_quota = rows_joined(&admin, "SHOW QUOTA FOR ORG 'org_alpha'").await;
    assert!(
        admin_quota.iter().any(|r| r.contains("s_alpha:all")),
        "admin quota missing: {admin_quota:?}"
    );
    assert_eq!(
        err_sqlstate(&rw, "SHOW QUOTA FOR ORG 'org_alpha'").await,
        "42501"
    );
    assert_eq!(err_sqlstate(&admin, "SHOW QUOTA").await, "42601");

    // SHOW USAGE unfiltered succeeds and SHOW USAGE FOR ORG enforces non-member refusal.
    let _ = rows_joined(&admin, "SHOW USAGE").await;
    let _ = rows_joined(&rw, "SHOW USAGE").await;
    assert_eq!(
        err_sqlstate(&rw, "SHOW USAGE FOR ORG 'org_alpha'").await,
        "42501"
    );

    // REQUEUE TRIGGER DLQ requires superuser or tenant_admin (42501 for regular user).
    assert_eq!(err_sqlstate(&rw, "REQUEUE TRIGGER DLQ 1").await, "42501");
    assert_eq!(err_sqlstate(&admin, "REQUEUE TRIGGER DLQ 1").await, "42704");

    drop(admin);
    drop(rw);
    h_admin.abort();
    h_rw.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn backup_and_restore_rejects_cross_tenant_over_wire() {
    let server = TestServer::start().await;
    server.exec("CREATE TENANT alpha ID 2").await.unwrap();
    server.exec("CREATE TENANT beta ID 3").await.unwrap();
    server
        .exec(&format!(
            "CREATE USER bk_alpha WITH PASSWORD '{PW}' ROLE tenant_admin TENANT 2"
        ))
        .await
        .unwrap();
    server
        .exec("GRANT BACKUP ON TENANT 2 TO bk_alpha")
        .await
        .unwrap();

    server.exec("SET TENANT = 'alpha'").await.unwrap();
    server
        .exec("CREATE COLLECTION a_docs (id TEXT PRIMARY KEY) WITH (engine='document_strict')")
        .await
        .unwrap();
    server.exec("SET TENANT = 'beta'").await.unwrap();
    server
        .exec("CREATE COLLECTION b_docs (id TEXT PRIMARY KEY) WITH (engine='document_strict')")
        .await
        .unwrap();
    server.exec("RESET TENANT").await.unwrap();

    let backup_bytes = drain_backup(&server.client, 2).await.expect("su backup t2");

    let (bk, h_bk) = server.connect_as("bk_alpha", PW).await.unwrap();

    // Own-tenant backup succeeds.
    let own_backup = drain_backup(&bk, 2).await;
    assert!(
        own_backup.is_ok(),
        "own-tenant backup must succeed: {own_backup:?}"
    );

    // Foreign-tenant backup is refused with SQLSTATE 42501.
    let Err(copy_out_err) = bk.copy_out("COPY (BACKUP TENANT 3) TO STDOUT").await else {
        panic!("cross-tenant backup must refuse");
    };
    assert_eq!(
        copy_out_err.as_db_error().map(|db| db.code().code()),
        Some("42501"),
        "{copy_out_err}"
    );

    // Foreign-tenant restore is refused with SQLSTATE 42501.
    let Err(copy_in_err) = bk
        .copy_in::<_, Bytes>("COPY tenant_restore(3) FROM STDIN")
        .await
    else {
        panic!("cross-tenant restore must refuse");
    };
    assert_eq!(
        copy_in_err.as_db_error().map(|db| db.code().code()),
        Some("42501"),
        "{copy_in_err}"
    );
    drop(backup_bytes);

    drop(bk);
    h_bk.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_if_not_exists_is_tenant_scoped_for_roles_users_and_service_accounts() {
    let server = TestServer::start().await;
    server.exec("CREATE TENANT alpha ID 2").await.unwrap();
    server.exec("CREATE TENANT beta ID 3").await.unwrap();

    server
        .exec(&format!(
            "CREATE USER ta_alpha WITH PASSWORD '{PW}' ROLE tenant_admin TENANT 2"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE USER u_alpha WITH PASSWORD '{PW}' ROLE readwrite TENANT 2"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE USER u_beta WITH PASSWORD '{PW}' ROLE readonly TENANT 3"
        ))
        .await
        .unwrap();

    server.exec("SET TENANT = 'alpha'").await.unwrap();
    server.exec("CREATE ROLE r_alpha").await.unwrap();
    server
        .exec("CREATE SERVICE ACCOUNT sa_alpha ROLE readonly")
        .await
        .unwrap();
    server.exec("SET TENANT = 'beta'").await.unwrap();
    server.exec("CREATE ROLE r_beta").await.unwrap();
    server
        .exec("CREATE SERVICE ACCOUNT sa_beta ROLE readonly")
        .await
        .unwrap();
    server.exec("RESET TENANT").await.unwrap();

    let (admin, h_admin) = server.connect_as("ta_alpha", PW).await.unwrap();

    // Own-tenant IF NOT EXISTS remains a no-op success.
    admin
        .simple_query("CREATE ROLE IF NOT EXISTS r_alpha")
        .await
        .expect("own-tenant CREATE ROLE IF NOT EXISTS");
    admin
        .simple_query(&format!(
            "CREATE USER IF NOT EXISTS u_alpha WITH PASSWORD '{PW}'"
        ))
        .await
        .expect("own-tenant CREATE USER IF NOT EXISTS");
    admin
        .simple_query("CREATE SERVICE ACCOUNT IF NOT EXISTS sa_alpha")
        .await
        .expect("own-tenant CREATE SERVICE ACCOUNT IF NOT EXISTS");

    // INHERIT privilege check runs before the IF NOT EXISTS short-circuit.
    assert_eq!(
        err_sqlstate(
            &admin,
            "CREATE ROLE IF NOT EXISTS r_alpha INHERIT superuser"
        )
        .await,
        "42501"
    );

    // Cross-tenant IF NOT EXISTS must fail with 42710 rather than returning Ok.
    assert_eq!(
        err_sqlstate(&admin, "CREATE ROLE IF NOT EXISTS r_beta").await,
        "42710"
    );
    assert_eq!(
        err_sqlstate(
            &admin,
            &format!("CREATE USER IF NOT EXISTS u_beta WITH PASSWORD '{PW}'")
        )
        .await,
        "42710"
    );
    assert_eq!(
        err_sqlstate(&admin, "CREATE SERVICE ACCOUNT IF NOT EXISTS sa_beta").await,
        "42710"
    );

    // A superuser is held to the same rule: a role of another tenant is a
    // name collision, not a no-op success.
    server
        .expect_error("CREATE ROLE IF NOT EXISTS r_beta", "already exists")
        .await;

    drop(admin);
    h_admin.abort();
}
