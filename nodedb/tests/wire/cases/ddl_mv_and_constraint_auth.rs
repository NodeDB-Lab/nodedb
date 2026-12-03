// SPDX-License-Identifier: BUSL-1.1

//! End-to-end pgwire authorization tests for `DROP MATERIALIZED VIEW` (periodic,
//! streaming, and `IF EXISTS`) and all four `constraint/handlers.rs` handlers
//! (`ADD CONSTRAINT ... TRANSITIONS`, `ADD TRANSITION CHECK`,
//! `ADD CONSTRAINT ... CHECK`, `DROP CONSTRAINT`).

use crate::harness::TestServer;

const PASSWORD: &str = "ddl-mv-constraint-secret-42";

type QueryResult = Result<(), (Option<String>, String)>;

async fn create_user(server: &TestServer, user: &str) {
    server
        .exec(&format!("CREATE USER {user} PASSWORD '{PASSWORD}'"))
        .await
        .unwrap_or_else(|e| panic!("create user {user}: {e}"));
    server
        .exec(&format!("GRANT ROLE readwrite TO {user}"))
        .await
        .unwrap_or_else(|e| panic!("grant readwrite to {user}: {e}"));
}

async fn exec_as(server: &TestServer, user: &str, sql: &str) -> QueryResult {
    let (client, handle) = server
        .connect_as(user, PASSWORD)
        .await
        .unwrap_or_else(|e| panic!("connect as {user}: {e}"));
    let result = client.simple_query(sql).await.map(|_| ()).map_err(|e| {
        if let Some(db) = e.as_db_error() {
            (Some(db.code().code().to_string()), db.message().to_string())
        } else {
            (None, e.to_string())
        }
    });
    drop(client);
    handle.abort();
    result
}

fn assert_denied(result: QueryResult, context: &str, needle: &str) {
    let (sqlstate, msg) = match result {
        Ok(()) => panic!("{context} must fail with 42501, but succeeded"),
        Err(err) => err,
    };
    assert_eq!(
        sqlstate.as_deref(),
        Some("42501"),
        "{context} must fail with 42501, got ({sqlstate:?}, {msg})"
    );
    assert!(
        msg.contains("permission denied") && msg.contains(needle),
        "{context} must mention 'permission denied' and '{needle}', got: {msg}"
    );
}

async fn add_and_drop_all_constraints_as(server: &TestServer, user: &str, coll: &str) {
    for sql in [
        format!(
            "ALTER COLLECTION {coll} ADD CONSTRAINT state_flow \
             ON COLUMN status TRANSITIONS ('draft' -> 'active')"
        ),
        format!(
            "ALTER COLLECTION {coll} ADD TRANSITION CHECK monotonic \
             (NEW.amount >= OLD.amount)"
        ),
        format!("ALTER COLLECTION {coll} ADD CONSTRAINT positive_amt CHECK (NEW.amount > 0)"),
        format!("DROP CONSTRAINT state_flow ON {coll}"),
        format!("DROP CONSTRAINT monotonic ON {coll}"),
        format!("DROP CONSTRAINT positive_amt ON {coll}"),
    ] {
        exec_as(server, user, &sql)
            .await
            .unwrap_or_else(|e| panic!("constraint op '{sql}' failed for '{user}': {e:?}"));
    }
}

async fn assert_all_constraints_denied(server: &TestServer, user: &str, coll: &str, needle: &str) {
    for (sql, op) in [
        (
            format!(
                "ALTER COLLECTION {coll} ADD CONSTRAINT denied_flow \
                 ON COLUMN status TRANSITIONS ('draft' -> 'active')"
            ),
            "ADD CONSTRAINT TRANSITIONS",
        ),
        (
            format!(
                "ALTER COLLECTION {coll} ADD TRANSITION CHECK denied_tc \
                 (NEW.amount >= OLD.amount)"
            ),
            "ADD TRANSITION CHECK",
        ),
        (
            format!("ALTER COLLECTION {coll} ADD CONSTRAINT denied_chk CHECK (NEW.amount > 0)"),
            "ADD CONSTRAINT CHECK",
        ),
        (
            format!("DROP CONSTRAINT existing_chk ON {coll}"),
            "DROP CONSTRAINT",
        ),
    ] {
        assert_denied(exec_as(server, user, &sql).await, op, needle);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drop_mv_tenant_admin_blocks_non_admin_owner_and_if_exists_bypass() {
    let server = TestServer::start_with_ddl_authorization("tenant_admin").await;
    create_user(&server, "mv_ta_owner").await;
    create_user(&server, "mv_ta_other").await;

    server
        .exec("GRANT ROLE tenant_admin TO mv_ta_owner")
        .await
        .expect("grant temp tenant_admin");
    exec_as(&server, "mv_ta_owner", "CREATE COLLECTION mv_ta_src")
        .await
        .expect("create src");
    exec_as(
        &server,
        "mv_ta_owner",
        "CREATE MATERIALIZED VIEW mv_ta_periodic ON mv_ta_src AS SELECT id FROM mv_ta_src",
    )
    .await
    .expect("create periodic mv");
    exec_as(
        &server,
        "mv_ta_owner",
        "CREATE CHANGE STREAM mv_ta_stream ON mv_ta_src",
    )
    .await
    .expect("create stream");
    exec_as(
        &server,
        "mv_ta_owner",
        "CREATE MATERIALIZED VIEW mv_ta_smv ON mv_ta_src STREAMING AS \
         SELECT status, COUNT(*) AS cnt FROM mv_ta_stream GROUP BY status",
    )
    .await
    .expect("create streaming mv");
    server
        .exec("REVOKE ROLE tenant_admin FROM mv_ta_owner")
        .await
        .expect("revoke tenant_admin");

    for (sql, what) in [
        ("DROP MATERIALIZED VIEW mv_ta_periodic", "drop periodic mv"),
        (
            "DROP MATERIALIZED VIEW IF EXISTS mv_ta_periodic",
            "drop periodic mv IF EXISTS",
        ),
        ("DROP MATERIALIZED VIEW mv_ta_smv", "drop streaming mv"),
        (
            "DROP MATERIALIZED VIEW IF EXISTS mv_ta_smv",
            "drop streaming mv IF EXISTS",
        ),
        (
            "DROP MATERIALIZED VIEW IF EXISTS mv_ta_missing",
            "drop missing mv IF EXISTS",
        ),
    ] {
        assert_denied(
            exec_as(&server, "mv_ta_owner", sql).await,
            what,
            "tenant_admin",
        );
        assert_denied(
            exec_as(&server, "mv_ta_other", sql).await,
            what,
            "tenant_admin",
        );
    }

    // Superuser / tenant_admin can drop periodic MV via IF EXISTS (no silent no-op bug)
    // and missing MV via IF EXISTS.
    server
        .exec("DROP MATERIALIZED VIEW IF EXISTS mv_ta_periodic")
        .await
        .expect("superuser drops periodic mv with IF EXISTS");
    server
        .exec("DROP MATERIALIZED VIEW mv_ta_periodic")
        .await
        .expect_err("periodic mv must be dropped rather than skipped by IF EXISTS");
    server
        .exec("DROP MATERIALIZED VIEW IF EXISTS mv_ta_smv")
        .await
        .expect("superuser drops streaming mv");
    server
        .exec("DROP MATERIALIZED VIEW IF EXISTS mv_ta_missing")
        .await
        .expect("superuser IF EXISTS on missing mv succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drop_mv_permission_and_mix_enforce_drop_policy_and_namespace_isolation() {
    // ── Permission mode ───────────────────────────────────────────────────────
    let server = TestServer::start_with_ddl_authorization("permission").await;
    create_user(&server, "perm_mv_owner").await;
    create_user(&server, "perm_mv_other").await;

    server
        .exec("GRANT CREATE COLLECTION ON DATABASE default TO perm_mv_owner")
        .await
        .expect("grant create");
    server
        .exec("GRANT CREATE COLLECTION ON DATABASE default TO perm_mv_other")
        .await
        .expect("grant create other");
    server
        .exec("CREATE COLLECTION perm_mv_src")
        .await
        .expect("create src");

    exec_as(
        &server,
        "perm_mv_owner",
        "CREATE MATERIALIZED VIEW perm_mv ON perm_mv_src AS SELECT id FROM perm_mv_src",
    )
    .await
    .expect("owner creates periodic mv");

    for sql in [
        "DROP MATERIALIZED VIEW perm_mv",
        "DROP MATERIALIZED VIEW IF EXISTS perm_mv",
        "DROP MATERIALIZED VIEW IF EXISTS perm_mv_ghost",
    ] {
        assert_denied(exec_as(&server, "perm_mv_other", sql).await, sql, "Drop");
    }

    // Same-name collection ownership by other user must NOT authorize dropping streaming MV.
    exec_as(
        &server,
        "perm_mv_other",
        "CREATE COLLECTION perm_collision_smv",
    )
    .await
    .expect("other creates collection with colliding name");
    server
        .exec("CREATE CHANGE STREAM perm_mv_cs ON perm_mv_src")
        .await
        .expect("create change stream");
    server
        .exec(
            "CREATE MATERIALIZED VIEW perm_collision_smv ON perm_mv_src STREAMING AS \
             SELECT status, COUNT(*) AS cnt FROM perm_mv_cs GROUP BY status",
        )
        .await
        .expect("superuser creates colliding streaming mv");
    assert_denied(
        exec_as(
            &server,
            "perm_mv_other",
            "DROP MATERIALIZED VIEW perm_collision_smv",
        )
        .await,
        "colliding collection owner cannot drop streaming MV",
        "Drop",
    );

    server
        .exec("GRANT DROP ON perm_mv TO perm_mv_other")
        .await
        .expect("grant drop periodic mv");
    server
        .exec("GRANT DROP ON perm_collision_smv TO perm_mv_other")
        .await
        .expect("grant drop streaming mv");
    exec_as(
        &server,
        "perm_mv_other",
        "DROP MATERIALIZED VIEW IF EXISTS perm_mv",
    )
    .await
    .expect("DROP grant permits periodic MV drop");
    exec_as(
        &server,
        "perm_mv_other",
        "DROP MATERIALIZED VIEW perm_collision_smv",
    )
    .await
    .expect("DROP grant permits streaming MV drop");
    server
        .exec("INSERT INTO perm_collision_smv { id: 'c1' }")
        .await
        .expect("colliding user collection must remain intact after dropping streaming MV");

    // ── Mix mode ──────────────────────────────────────────────────────────────
    let mix_server = TestServer::start_with_ddl_authorization("mix").await;
    create_user(&mix_server, "mix_mv_owner").await;
    create_user(&mix_server, "mix_mv_other").await;

    mix_server
        .exec("GRANT CREATE COLLECTION ON DATABASE default TO mix_mv_owner")
        .await
        .expect("grant create");
    mix_server
        .exec("CREATE COLLECTION mix_mv_src")
        .await
        .expect("create src");
    exec_as(
        &mix_server,
        "mix_mv_owner",
        "CREATE MATERIALIZED VIEW mix_mv ON mix_mv_src AS SELECT id FROM mix_mv_src",
    )
    .await
    .expect("owner creates mv");

    mix_server
        .exec("GRANT DROP ON mix_mv TO mix_mv_other")
        .await
        .expect("grant drop");
    for sql in [
        "DROP MATERIALIZED VIEW mix_mv",
        "DROP MATERIALIZED VIEW IF EXISTS mix_mv",
        "DROP MATERIALIZED VIEW IF EXISTS mix_ghost",
    ] {
        assert_denied(
            exec_as(&mix_server, "mix_mv_other", sql).await,
            sql,
            "owner",
        );
    }

    exec_as(
        &mix_server,
        "mix_mv_owner",
        "DROP MATERIALIZED VIEW IF EXISTS mix_mv",
    )
    .await
    .expect("owner drops own mv in mix mode");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn constraints_follow_ddl_authorization_across_all_four_modes() {
    // 1. open
    let open = TestServer::start_with_ddl_authorization("open").await;
    create_user(&open, "c_open").await;
    open.exec("CREATE COLLECTION c_open_coll")
        .await
        .expect("create");
    add_and_drop_all_constraints_as(&open, "c_open", "c_open_coll").await;

    // 2. tenant_admin (even owner denied; tenant_admin passes)
    let ta = TestServer::start_with_ddl_authorization("tenant_admin").await;
    create_user(&ta, "c_ta_owner").await;
    create_user(&ta, "c_ta_admin").await;
    ta.exec("GRANT ROLE tenant_admin TO c_ta_owner")
        .await
        .expect("grant temp admin");
    exec_as(&ta, "c_ta_owner", "CREATE COLLECTION c_ta_coll")
        .await
        .expect("owner creates");
    ta.exec("REVOKE ROLE tenant_admin FROM c_ta_owner")
        .await
        .expect("revoke admin");
    ta.exec("GRANT ROLE tenant_admin TO c_ta_admin")
        .await
        .expect("grant admin");
    ta.exec("ALTER COLLECTION c_ta_coll ADD CONSTRAINT existing_chk CHECK (NEW.amount > 0)")
        .await
        .expect("seed constraint");
    assert_all_constraints_denied(&ta, "c_ta_owner", "c_ta_coll", "tenant_admin").await;
    add_and_drop_all_constraints_as(&ta, "c_ta_admin", "c_ta_coll").await;

    // 3. permission (Alter grant unlocks all 4 handlers)
    let perm = TestServer::start_with_ddl_authorization("permission").await;
    create_user(&perm, "c_perm_user").await;
    perm.exec("CREATE COLLECTION c_perm_coll")
        .await
        .expect("create");
    perm.exec("ALTER COLLECTION c_perm_coll ADD CONSTRAINT existing_chk CHECK (NEW.amount > 0)")
        .await
        .expect("seed constraint");
    assert_all_constraints_denied(&perm, "c_perm_user", "c_perm_coll", "Alter").await;
    perm.exec("GRANT ALTER ON c_perm_coll TO c_perm_user")
        .await
        .expect("grant alter");
    add_and_drop_all_constraints_as(&perm, "c_perm_user", "c_perm_coll").await;

    // 4. mix (owner succeeds; non-owner with GRANT ALTER denied)
    let mix = TestServer::start_with_ddl_authorization("mix").await;
    create_user(&mix, "c_mix_owner").await;
    create_user(&mix, "c_mix_other").await;
    mix.exec("GRANT CREATE COLLECTION ON DATABASE default TO c_mix_owner")
        .await
        .expect("grant create");
    exec_as(&mix, "c_mix_owner", "CREATE COLLECTION c_mix_coll")
        .await
        .expect("owner creates");
    exec_as(
        &mix,
        "c_mix_owner",
        "ALTER COLLECTION c_mix_coll ADD CONSTRAINT existing_chk CHECK (NEW.amount > 0)",
    )
    .await
    .expect("owner seeds constraint");
    mix.exec("GRANT ALTER ON c_mix_coll TO c_mix_other")
        .await
        .expect("grant alter");
    assert_all_constraints_denied(&mix, "c_mix_other", "c_mix_coll", "owner").await;
    add_and_drop_all_constraints_as(&mix, "c_mix_owner", "c_mix_coll").await;
}
