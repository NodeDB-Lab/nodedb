// SPDX-License-Identifier: BUSL-1.1

//! End-to-end pgwire tests enforcing `ALTER` permission on every `DEFINE EVENT`
//! `THEN` target collection and requiring `tenant_admin` (or superuser) when
//! targets cannot be statically resolved.

use crate::harness::TestServer;

fn test_secret(tag: &str) -> String {
    format!("wire-event-secret-{tag}-42")
}

async fn connect_user(
    server: &TestServer,
    user: &str,
    pw: &str,
) -> (tokio_postgres::Client, tokio::task::JoinHandle<()>) {
    server
        .connect_as(user, pw)
        .await
        .unwrap_or_else(|e| panic!("connect as {user}: {e}"))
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
async fn define_event_requires_alter_on_then_targets_and_admin_on_unresolvable() {
    let server = TestServer::start().await;
    let pw_user = test_secret("ev_user");
    let pw_dst_only = test_secret("dst_only");
    let pw_admin = test_secret("ev_admin");

    for coll in ["ev_src", "ev_dst", "ev_secret"] {
        server
            .exec(&format!("CREATE COLLECTION {coll}"))
            .await
            .unwrap();
    }

    server.exec("CREATE ROLE ev_role").await.unwrap();
    server.exec("CREATE ROLE dst_only_role").await.unwrap();
    server
        .exec(&format!(
            "CREATE USER ev_user WITH PASSWORD '{pw_user}' ROLE ev_role"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE USER ev_dst_only WITH PASSWORD '{pw_dst_only}' ROLE dst_only_role"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE USER ev_admin WITH PASSWORD '{pw_admin}' ROLE ev_role"
        ))
        .await
        .unwrap();
    server
        .exec("GRANT ROLE tenant_admin TO ev_admin")
        .await
        .unwrap();

    // `ev_user` holds ALTER only on `ev_src` initially.
    server
        .exec("GRANT ALTER ON ev_src TO ev_role")
        .await
        .unwrap();
    // `ev_dst_only` holds ALTER only on `ev_dst` (lacks ALTER on `ON ev_src`).
    server
        .exec("GRANT ALTER ON ev_dst TO dst_only_role")
        .await
        .unwrap();

    let (user_client, h_user) = connect_user(&server, "ev_user", &pw_user).await;
    let (dst_only_client, h_dst_only) = connect_user(&server, "ev_dst_only", &pw_dst_only).await;
    let (admin_client, h_admin) = connect_user(&server, "ev_admin", &pw_admin).await;

    // 1. Constant SELECT 1 or writes back into `ev_src` need only ALTER on `ev_src`.
    user_client
        .simple_query("DEFINE EVENT ev_noop ON ev_src WHEN INSERT THEN SELECT 1")
        .await
        .expect("DEFINE EVENT THEN SELECT 1 must succeed with ALTER on ON collection");
    user_client
        .simple_query(
            "DEFINE EVENT ev_self ON ev_src WHEN INSERT THEN INSERT INTO $collection (id) VALUES ($document_id)",
        )
        .await
        .expect("DEFINE EVENT targeting $collection must succeed with ALTER on ON collection");

    // 2. Writing/reading `ev_dst` or `ev_secret` without ALTER on that target fails with 42501.
    for (name, sql) in [
        (
            "missing_dst_insert",
            "DEFINE EVENT missing_dst_insert ON ev_src WHEN INSERT THEN INSERT INTO ev_dst (id) VALUES ($document_id)",
        ),
        (
            "missing_dst_upsert",
            "DEFINE EVENT missing_dst_upsert ON ev_src WHEN INSERT THEN UPSERT INTO ev_dst { id: $document_id }",
        ),
        (
            "missing_secret_subquery",
            "DEFINE EVENT missing_secret_subquery ON ev_src WHEN INSERT THEN INSERT INTO ev_src (id) SELECT id FROM ev_secret",
        ),
        (
            "missing_secret_cte_shadow",
            "DEFINE EVENT missing_secret_cte_shadow ON ev_src WHEN INSERT THEN WITH ev_secret AS (SELECT * FROM ev_secret) SELECT * FROM ev_secret",
        ),
    ] {
        let code = err_sqlstate(&user_client, sql).await;
        assert_eq!(code, "42501", "{name} must be refused with 42501");

        // Denied definitions must not persist in catalog.
        let remove_code =
            err_sqlstate(&server.client, &format!("REMOVE EVENT {name} ON ev_src")).await;
        assert_eq!(remove_code, "42704");
    }

    // 3. Granting ALTER on `ev_dst` opens DEFINE EVENT targeting `ev_dst`, including
    //    CASE WHEN ... THEN inside the THEN action, while `ev_secret` stays denied.
    server
        .exec("GRANT ALTER ON ev_dst TO ev_role")
        .await
        .unwrap();
    user_client
        .simple_query(
            "DEFINE EVENT ev_to_dst ON ev_src WHEN INSERT THEN \
             INSERT INTO ev_dst (id) VALUES ($document_id)",
        )
        .await
        .expect("DEFINE EVENT with ALTER on both ON and THEN targets must succeed");
    user_client
        .simple_query(
            "DEFINE EVENT ev_case_when ON ev_src WHEN INSERT OR UPDATE THEN \
             INSERT INTO ev_dst (id, op) VALUES ($document_id, CASE WHEN $operation = 'INSERT' THEN 'i' ELSE 'o' END)",
        )
        .await
        .expect("CASE WHEN...THEN inside THEN action must parse and authorize cleanly");

    let still_denied = err_sqlstate(
        &user_client,
        "DEFINE EVENT ev_still_denied ON ev_src WHEN INSERT THEN \
         UPDATE ev_dst SET op = (SELECT op FROM ev_secret LIMIT 1)",
    )
    .await;
    assert_eq!(still_denied, "42501");

    // 4. Holding ALTER on THEN target without ALTER on ON collection fails with 42501.
    let no_on = err_sqlstate(
        &dst_only_client,
        "DEFINE EVENT ev_no_on ON ev_src WHEN INSERT THEN \
         INSERT INTO ev_dst (id) VALUES ($document_id)",
    )
    .await;
    assert_eq!(no_on, "42501");

    // 5. Unresolvable THEN targets require tenant_admin or superuser (42501).
    for (name, sql) in [
        (
            "unresolvable_ddl",
            "DEFINE EVENT unresolvable_ddl ON ev_src WHEN INSERT THEN CREATE COLLECTION sneaky_ev_coll",
        ),
        (
            "unresolvable_tvf",
            "DEFINE EVENT unresolvable_tvf ON ev_src WHEN INSERT THEN SELECT * FROM some_tvf(1)",
        ),
        (
            "unresolvable_quoted_ph",
            "DEFINE EVENT unresolvable_quoted_ph ON ev_src WHEN INSERT THEN SELECT '$document_id'",
        ),
        (
            "unresolvable_table_stmt",
            "DEFINE EVENT unresolvable_table_stmt ON ev_src WHEN INSERT THEN TABLE ev_secret",
        ),
        (
            "unresolvable_syntax",
            "DEFINE EVENT unresolvable_syntax ON ev_src WHEN INSERT THEN not valid sql",
        ),
    ] {
        let code = err_sqlstate(&user_client, sql).await;
        assert_eq!(
            code, "42501",
            "{name} without tenant_admin must fail with 42501"
        );
    }

    // Tenant admin and superuser are permitted even on unresolvable/cross-target THEN bodies.
    admin_client
        .simple_query(
            "DEFINE EVENT admin_cross ON ev_src WHEN INSERT THEN \
             INSERT INTO ev_secret (id) VALUES ($document_id)",
        )
        .await
        .expect("tenant_admin may define events on any collection");
    admin_client
        .simple_query(
            "DEFINE EVENT admin_unresolvable ON ev_src WHEN INSERT THEN \
             CREATE COLLECTION ev_admin_target",
        )
        .await
        .expect("tenant_admin may define events with unresolvable THEN targets");
    server
        .exec("DEFINE EVENT su_unresolvable ON ev_src WHEN INSERT THEN SELECT * FROM some_tvf(1)")
        .await
        .expect("superuser may define events with unresolvable THEN targets");

    server
        .expect_error("SELECT * FROM sneaky_ev_coll", "does not exist")
        .await;

    drop(user_client);
    drop(dst_only_client);
    drop(admin_client);
    h_user.abort();
    h_dst_only.abort();
    h_admin.abort();
}
