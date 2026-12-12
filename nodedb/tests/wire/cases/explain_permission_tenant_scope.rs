// SPDX-License-Identifier: BUSL-1.1

//! `EXPLAIN PERMISSION` and `EXPLAIN SCOPE` answer only for the caller, for a
//! tenant admin's own tenant, or for a superuser. A user of another tenant and
//! an unknown user answer the same error.

use crate::harness::TestServer;

fn test_credential(label: &str) -> String {
    format!("{label}-{}-v1", std::process::id())
}

async fn sqlstate_of(client: &tokio_postgres::Client, sql: &str) -> Option<String> {
    match client.simple_query(sql).await {
        Ok(_) => None,
        Err(err) => Some(
            err.as_db_error()
                .map(|db| db.code().code().to_string())
                .unwrap_or_else(|| panic!("expected DbError SQLSTATE for '{sql}', got: {err:?}")),
        ),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn explain_reaches_only_the_callers_own_tenant() {
    let server = TestServer::start().await;
    let admin_cred = test_credential("ex_admin");
    let rw_cred = test_credential("ex_rw");
    let other_cred = test_credential("ex_other");

    server.exec("CREATE TENANT ex_t2 ID 2").await.unwrap();
    server.exec("CREATE TENANT ex_t3 ID 3").await.unwrap();
    for (name, cred, role, tenant) in [
        ("ex_admin", &admin_cred, "tenant_admin", 2),
        ("ex_rw", &rw_cred, "readwrite", 2),
        ("ex_other", &other_cred, "readwrite", 3),
    ] {
        server
            .exec(&format!(
                "CREATE USER {name} WITH PASSWORD '{cred}' ROLE {role} TENANT {tenant}"
            ))
            .await
            .unwrap();
    }

    let (admin, _h_admin) = server.connect_as("ex_admin", &admin_cred).await.unwrap();
    let (rw, _h_rw) = server.connect_as("ex_rw", &rw_cred).await.unwrap();
    let (_other, _h_other) = server.connect_as("ex_other", &other_cred).await.unwrap();

    // EXPLAIN SCOPE names a user by the numeric id scope grants are keyed by.
    let sessions = server
        .query_named_rows("SHOW SESSIONS")
        .await
        .expect("show sessions");
    let id_of = |name: &str| -> String {
        sessions
            .iter()
            .find(|row| row.get("db_user").map(String::as_str) == Some(name))
            .and_then(|row| row.get("user_id").cloned())
            .unwrap_or_else(|| panic!("no session for {name}: {sessions:?}"))
    };
    let (rw_id, admin_id, other_id) = (id_of("ex_rw"), id_of("ex_admin"), id_of("ex_other"));

    let perm = |user: &str| format!("EXPLAIN PERMISSION READ ON ex_docs FOR AUTH USER '{user}'");
    let scope = |user: &str| format!("EXPLAIN SCOPE FOR AUTH USER '{user}'");

    // A tenant admin explains a user of the own tenant.
    assert_eq!(sqlstate_of(&admin, &perm("ex_rw")).await, None);
    assert_eq!(sqlstate_of(&admin, &scope(&rw_id)).await, None);

    // A tenant admin cannot reach another tenant. An unknown user answers the same.
    for user in ["ex_other", "ex_missing"] {
        assert_eq!(
            sqlstate_of(&admin, &perm(user)).await.as_deref(),
            Some("42704"),
            "EXPLAIN PERMISSION for {user}"
        );
    }
    for id in [other_id.as_str(), "999999"] {
        assert_eq!(
            sqlstate_of(&admin, &scope(id)).await.as_deref(),
            Some("42704"),
            "EXPLAIN SCOPE for id {id}"
        );
    }

    // A regular user explains only the own account.
    assert_eq!(sqlstate_of(&rw, &perm("ex_rw")).await, None);
    assert_eq!(
        sqlstate_of(&rw, &perm("ex_admin")).await.as_deref(),
        Some("42501")
    );
    assert_eq!(sqlstate_of(&rw, &scope(&rw_id)).await, None);
    // A missing user answers a regular user the same refusal as a present one.
    assert_eq!(
        sqlstate_of(&rw, &perm("ex_missing")).await.as_deref(),
        Some("42501")
    );
    assert_eq!(
        sqlstate_of(&rw, &scope("999999")).await.as_deref(),
        Some("42501")
    );
    assert_eq!(
        sqlstate_of(&rw, &scope(&admin_id)).await.as_deref(),
        Some("42501")
    );

    // A superuser explains any user.
    assert!(
        server.exec(&perm("ex_other")).await.is_ok(),
        "superuser explains a user of another tenant"
    );
}
