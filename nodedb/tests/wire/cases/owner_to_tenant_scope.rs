// SPDX-License-Identifier: BUSL-1.1

//! Wire tests ensuring `OWNER TO` on collections, functions, and triggers
//! confines target owners to the caller's tenant unless superuser.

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
async fn owner_to_enforces_caller_tenant_unless_superuser() {
    let server = TestServer::start().await;
    let ta_cred = test_credential("own_ta");
    let peer_cred = test_credential("own_peer");
    let beta_cred = test_credential("own_beta");
    let buf_cred = test_credential("own_buf");

    server.exec("CREATE TENANT own_alpha ID 2").await.unwrap();
    server.exec("CREATE TENANT own_beta ID 3").await.unwrap();
    server
        .exec(&format!(
            "CREATE USER own_admin_a WITH PASSWORD '{ta_cred}' ROLE tenant_admin TENANT 2"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE USER own_peer_a WITH PASSWORD '{peer_cred}' ROLE readwrite TENANT 2"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE USER own_user_b WITH PASSWORD '{beta_cred}' ROLE readwrite TENANT 3"
        ))
        .await
        .unwrap();

    let (admin_a, h_admin) = server.connect_as("own_admin_a", &ta_cred).await.unwrap();

    for sql in [
        "CREATE COLLECTION own_col",
        "CREATE COLLECTION own_audit",
        "CREATE FUNCTION own_fn(x INT) RETURNS INT AS SELECT x + 1",
        "CREATE TRIGGER own_trg AFTER INSERT ON own_col FOR EACH ROW BEGIN INSERT INTO own_audit (id) VALUES (NEW.id); END",
    ] {
        admin_a
            .simple_query(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    // Missing and cross-tenant users must both refuse with 42704.
    for target in ["own_ghost", "own_user_b"] {
        for sql in [
            format!("ALTER COLLECTION own_col OWNER TO {target}"),
            format!("ALTER FUNCTION own_fn OWNER TO {target}"),
            format!("ALTER TRIGGER own_trg OWNER TO {target}"),
        ] {
            assert_eq!(err_sqlstate(&admin_a, &sql).await, "42704", "{sql}");
        }
    }

    // Same-tenant target user succeeds for all three object types.
    for sql in [
        "ALTER COLLECTION own_col OWNER TO own_peer_a",
        "ALTER FUNCTION own_fn OWNER TO own_peer_a",
        "ALTER TRIGGER own_trg OWNER TO own_peer_a",
    ] {
        admin_a
            .simple_query(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    // Buffered same-tenant user created earlier in the same transaction is visible.
    admin_a.simple_query("BEGIN").await.unwrap();
    admin_a
        .simple_query(&format!(
            "CREATE USER own_buf_a WITH PASSWORD '{buf_cred}' ROLE readwrite"
        ))
        .await
        .unwrap();
    admin_a
        .simple_query("ALTER COLLECTION own_col OWNER TO own_buf_a")
        .await
        .unwrap();
    admin_a
        .simple_query("ALTER FUNCTION own_fn OWNER TO own_buf_a")
        .await
        .unwrap();
    admin_a
        .simple_query("ALTER TRIGGER own_trg OWNER TO own_buf_a")
        .await
        .unwrap();
    admin_a.simple_query("COMMIT").await.unwrap();

    drop(admin_a);
    h_admin.abort();

    // Superuser may transfer ownership across tenant boundaries.
    server.exec("SET TENANT = 'own_alpha'").await.unwrap();
    server
        .exec("ALTER COLLECTION own_col OWNER TO own_user_b")
        .await
        .unwrap();
    server
        .exec("ALTER FUNCTION own_fn OWNER TO own_user_b")
        .await
        .unwrap();
    server
        .exec("ALTER TRIGGER own_trg OWNER TO own_user_b")
        .await
        .unwrap();
    server.exec("RESET TENANT").await.unwrap();
}
