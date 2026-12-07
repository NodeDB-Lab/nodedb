// SPDX-License-Identifier: BUSL-1.1

//! Wire tests for superuser role/account guards (`42501`) and last active
//! superuser protection (`55006`), including transaction-buffered visibility.

use crate::harness::TestServer;

fn test_credential(label: &str) -> String {
    format!("{label}-{}-v1", std::process::id())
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
async fn tenant_admin_blocked_from_superuser_role_user_service_account_and_api_keys() {
    let server = TestServer::start().await;
    let ta_cred = test_credential("sg_ta");
    let rw_cred = test_credential("sg_rw");
    let su_cred = test_credential("sg_su");

    server.exec("CREATE TENANT sg_t2 ID 2").await.unwrap();
    server
        .exec(&format!(
            "CREATE USER sg_admin WITH PASSWORD '{ta_cred}' ROLE tenant_admin TENANT 2"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE USER sg_rw WITH PASSWORD '{rw_cred}' ROLE readwrite TENANT 2"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE USER sg_su WITH PASSWORD '{su_cred}' ROLE superuser TENANT 2"
        ))
        .await
        .unwrap();

    server.exec("CREATE API KEY FOR sg_su").await.unwrap();
    let su_keys = server
        .query_named_rows("LIST API KEYS FOR sg_su")
        .await
        .expect("list superuser api keys");
    let su_key_id = su_keys
        .first()
        .and_then(|r| r.get("key_id"))
        .cloned()
        .expect("superuser key_id");

    let (admin, h_admin) = server.connect_as("sg_admin", &ta_cred).await.unwrap();
    admin
        .simple_query("CREATE API KEY FOR sg_admin")
        .await
        .unwrap();

    for sql in [
        "CREATE SERVICE ACCOUNT sg_svc_su ROLE superuser",
        "CREATE SERVICE ACCOUNT sg_svc_su_ci ROLE SUPERUSER",
        "CREATE SERVICE ACCOUNT IF NOT EXISTS sg_svc_su_if ROLE superuser",
        "CREATE ROLE superuser",
        "CREATE ROLE SUPERUSER",
        "ALTER ROLE superuser SET INHERIT readwrite",
        "DROP ROLE superuser",
        &format!("ALTER USER sg_su SET PASSWORD '{ta_cred}'"),
        "ALTER USER sg_su SET ROLE readwrite",
        "ALTER USER sg_su MUST CHANGE PASSWORD",
        "ALTER USER sg_su PASSWORD NEVER EXPIRES",
        "ALTER USER sg_su SET DEFAULT DATABASE default",
        "DROP USER sg_su",
        "GRANT readwrite TO sg_su",
        "REVOKE superuser FROM sg_su",
        "REVOKE ROLE superuser FROM sg_su",
        "CREATE API KEY FOR sg_su",
        "LIST API KEYS FOR sg_su",
        "SHOW API KEYS FOR sg_su",
        &format!("REVOKE API KEY {su_key_id}"),
    ] {
        assert_eq!(err_sqlstate(&admin, sql).await, "42501", "{sql}");
    }

    let (rw, h_rw) = server.connect_as("sg_rw", &rw_cred).await.unwrap();
    assert_eq!(
        err_sqlstate(&rw, "LIST API KEYS FOR sg_admin").await,
        "42501"
    );

    drop(rw);
    drop(admin);
    h_rw.abort();
    h_admin.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn last_active_superuser_protected_with_55006_including_txn_buffer() {
    let server = TestServer::start().await;
    let temp_cred = test_credential("sg_temp_su");
    let second_cred = test_credential("sg_second_su");

    // `nodedb` is the sole active superuser right after boot.
    assert_eq!(
        err_sqlstate(&server.client, "ALTER USER nodedb SET ROLE readwrite").await,
        "55006"
    );

    // Creating a second superuser in the same txn lets `nodedb` be demoted,
    // after which dropping that buffered superuser leaves zero and fails `55006`.
    server.exec("BEGIN").await.unwrap();
    server
        .exec(&format!(
            "CREATE USER sg_temp WITH PASSWORD '{temp_cred}' ROLE superuser"
        ))
        .await
        .unwrap();
    server
        .exec("ALTER USER nodedb SET ROLE readwrite")
        .await
        .unwrap();
    assert_eq!(
        err_sqlstate(&server.client, "DROP USER sg_temp").await,
        "55006"
    );
    server.exec("ROLLBACK").await.unwrap();

    // Same buffered view must refuse revoking `superuser` from the last remaining one.
    server.exec("BEGIN").await.unwrap();
    server
        .exec(&format!(
            "CREATE USER sg_temp2 WITH PASSWORD '{temp_cred}' ROLE superuser"
        ))
        .await
        .unwrap();
    server
        .exec("ALTER USER nodedb SET ROLE readwrite")
        .await
        .unwrap();
    assert_eq!(
        err_sqlstate(&server.client, "REVOKE ROLE superuser FROM sg_temp2").await,
        "55006"
    );
    server.exec("ROLLBACK").await.unwrap();

    // Two committed superusers: demoting one inside a txn makes dropping the
    // other in that txn refuse with `55006`.
    server
        .exec(&format!(
            "CREATE USER sg_second WITH PASSWORD '{second_cred}' ROLE superuser"
        ))
        .await
        .unwrap();
    let (su2, h_su2) = server.connect_as("sg_second", &second_cred).await.unwrap();
    su2.simple_query("BEGIN").await.unwrap();
    su2.simple_query("ALTER USER sg_second SET ROLE readwrite")
        .await
        .unwrap();
    assert_eq!(err_sqlstate(&su2, "DROP USER nodedb").await, "55006");
    su2.simple_query("ROLLBACK").await.unwrap();

    drop(su2);
    h_su2.abort();

    server.exec("DROP USER sg_second").await.unwrap();
}
