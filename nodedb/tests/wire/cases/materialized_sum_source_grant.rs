// SPDX-License-Identifier: BUSL-1.1

//! Wire-level tests for `ALTER COLLECTION ... ADD COLUMN ... MATERIALIZED_SUM`:
//!
//! 1. Caller must hold `Permission::Read` on the source collection (`42501`).
//! 2. Source must be an active, summable document collection (`42P01` when
//!    missing/dropped; `0A000` for KV, columnar, timeseries, CRDT,
//!    vector-primary, and arrays).
//! 3. Policy refusals on the source collection in default and non-default
//!    databases:
//!    - any redaction rule on `value_expr` or `join_column` (`42501`)
//!    - any restricting RLS read policy (`0A000`)
//!    - any governing permission tree for non-superuser callers (`0A000`)

use crate::harness::TestServer;

const PASSWORD: &str = "ms-src-grant-secret-77";

type QueryResult = Result<(), (Option<String>, String)>;

async fn create_role_user(server: &TestServer, user: &str, role: &str) {
    server
        .exec(&format!(
            "CREATE USER {user} WITH PASSWORD '{PASSWORD}' ROLE {role}"
        ))
        .await
        .unwrap_or_else(|e| panic!("create user {user}: {e}"));
}

async fn exec_as(server: &TestServer, user: &str, database: &str, sql: &str) -> QueryResult {
    let (client, handle) = server
        .connect_as_database(user, PASSWORD, database)
        .await
        .unwrap_or_else(|e| panic!("connect as {user} on {database}: {e}"));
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

fn assert_sqlstate(res: QueryResult, expected: &str, context: &str) {
    match res {
        Ok(()) => panic!("{context}: expected SQLSTATE {expected}, but succeeded"),
        Err((sqlstate, msg)) => assert_eq!(
            sqlstate.as_deref(),
            Some(expected),
            "{context}: expected SQLSTATE {expected}, got ({sqlstate:?}, {msg})"
        ),
    }
}

fn add_sum_sql(target: &str, col: &str, source: &str, join_col: &str, val_col: &str) -> String {
    format!(
        "ALTER COLLECTION {target} ADD COLUMN {col} DECIMAL MATERIALIZED_SUM \
         SOURCE {source} ON {source}.{join_col} = {target}.id VALUE {source}.{val_col}"
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn materialized_sum_requires_source_read_and_summable_document_source() {
    let server = TestServer::start_with_ddl_authorization("owner").await;
    server
        .exec("CREATE ROLE ms_nobody")
        .await
        .expect("create role");
    create_role_user(&server, "ms_actor", "ms_nobody").await;
    create_role_user(&server, "ms_writer", "readwrite").await;

    server
        .exec(
            "CREATE COLLECTION ms_secret_src (id TEXT PRIMARY KEY, account_id TEXT, amount DECIMAL) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create source");
    exec_as(
        &server,
        "ms_actor",
        "default",
        "CREATE COLLECTION ms_actor_tgt (id TEXT PRIMARY KEY) WITH (engine='document_strict')",
    )
    .await
    .expect("actor creates target");

    // Actor owns target, lacks Read on ms_secret_src -> 42501.
    let bind_sql = add_sum_sql(
        "ms_actor_tgt",
        "balance",
        "ms_secret_src",
        "account_id",
        "amount",
    );
    assert_sqlstate(
        exec_as(&server, "ms_actor", "default", &bind_sql).await,
        "42501",
        "actor lacking Read on source",
    );

    // Granting SELECT unblocks the binding.
    server
        .exec("GRANT SELECT ON ms_secret_src TO ms_actor")
        .await
        .expect("grant select");
    exec_as(&server, "ms_actor", "default", &bind_sql)
        .await
        .expect("binding succeeds once Read granted");

    // Non-summable and absent/dropped source checks.
    server
        .exec("CREATE COLLECTION ms_tgt (id TEXT PRIMARY KEY) WITH (engine='document_strict')")
        .await
        .expect("create ms_tgt");

    server
        .expect_error(
            &add_sum_sql(
                "ms_tgt",
                "b_missing",
                "ms_missing_src",
                "account_id",
                "amount",
            ),
            "42P01",
        )
        .await;

    server
        .exec(
            "CREATE COLLECTION ms_dropped_src (id TEXT PRIMARY KEY, account_id TEXT, amount INT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create droppable source");
    server
        .exec("DROP COLLECTION ms_dropped_src")
        .await
        .expect("drop source");
    server
        .expect_error(
            &add_sum_sql("ms_tgt", "b_drop", "ms_dropped_src", "account_id", "amount"),
            "42P01",
        )
        .await;

    for (col, ddl, src) in [
        (
            "b_kv",
            "CREATE COLLECTION ms_kv_src (id TEXT PRIMARY KEY, account_id TEXT, amount INT) WITH (engine='kv')",
            "ms_kv_src",
        ),
        (
            "b_col",
            "CREATE COLLECTION ms_col_src COLUMNS (id TEXT, account_id TEXT, amount BIGINT) WITH (engine='columnar')",
            "ms_col_src",
        ),
        (
            "b_ts",
            "CREATE COLLECTION ms_ts_src COLUMNS (ts BIGINT TIME_KEY, account_id TEXT, amount DOUBLE) WITH (engine='timeseries')",
            "ms_ts_src",
        ),
        (
            "b_crdt",
            "CREATE COLLECTION ms_crdt_src (id TEXT PRIMARY KEY, account_id TEXT, amount INT) WITH (crdt='true')",
            "ms_crdt_src",
        ),
        (
            "b_vec",
            "CREATE COLLECTION ms_vec_src (id STRING PRIMARY KEY, vec VECTOR(3), account_id STRING, amount FLOAT) WITH (engine='vector', primary='vector', vector_field='vec', dim=3)",
            "ms_vec_src",
        ),
        (
            "b_arr",
            "CREATE ARRAY ms_arr_src DIMS (x INT64 [0..3]) ATTRS (account_id STRING, amount INT64) TILE_EXTENTS (2)",
            "ms_arr_src",
        ),
    ] {
        server.exec(ddl).await.expect("create non-summable source");
        server
            .expect_error(
                &add_sum_sql("ms_tgt", col, src, "account_id", "amount"),
                "0A000",
            )
            .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn materialized_sum_refuses_redaction_rls_and_permission_tree_in_default_and_named_database()
{
    let default_srv = TestServer::start().await;
    exercise_f2_on(&default_srv, "default").await;

    let (scoped_srv, db_name) = TestServer::with_database("ms_f2_db").await;
    exercise_f2_on(&scoped_srv, &db_name).await;
}

async fn exercise_f2_on(server: &TestServer, db: &str) {
    create_role_user(server, "f2_user", "readwrite").await;
    server
        .exec(&format!("GRANT ALL ON DATABASE {db} TO f2_user"))
        .await
        .expect("grant db");

    exec_as(
        server,
        "f2_user",
        db,
        "CREATE COLLECTION f2_tgt (id TEXT PRIMARY KEY) WITH (engine='document_strict')",
    )
    .await
    .expect("f2_user creates target");

    // Redaction rule on value_expr or join_column (held by any role) -> 42501.
    server
        .exec(
            "CREATE COLLECTION f2_red_src \
             (id TEXT PRIMARY KEY, account_id TEXT, amount INT, secret_tag TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create f2_red_src");
    server
        .exec(
            "CREATE REDACTION POLICY f2_mask_val ON f2_red_src FOR ROLE analyst \
             (amount MASK '0', secret_tag MASK '***')",
        )
        .await
        .expect("create value redaction policy");
    assert_sqlstate(
        exec_as(
            server,
            "f2_user",
            db,
            &add_sum_sql("f2_tgt", "b_red_val", "f2_red_src", "account_id", "amount"),
        )
        .await,
        "42501",
        "redacted VALUE column",
    );

    server
        .exec(
            "CREATE COLLECTION f2_red_join_src \
             (id TEXT PRIMARY KEY, secret_acc TEXT, amount INT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create f2_red_join_src");
    server
        .exec(
            "CREATE REDACTION POLICY f2_mask_join ON f2_red_join_src FOR ROLE analyst \
             (secret_acc MASK '***')",
        )
        .await
        .expect("create join redaction policy");
    assert_sqlstate(
        exec_as(
            server,
            "f2_user",
            db,
            &add_sum_sql(
                "f2_tgt",
                "b_red_join",
                "f2_red_join_src",
                "secret_acc",
                "amount",
            ),
        )
        .await,
        "42501",
        "redacted join column",
    );

    // Unredacted columns on f2_red_join_src (join on id, sum on amount) are allowed.
    exec_as(
        server,
        "f2_user",
        db,
        &add_sum_sql("f2_tgt", "b_ok_clean", "f2_red_join_src", "id", "amount"),
    )
    .await
    .expect("unredacted columns on source with unrelated redacted field must succeed");

    // Restricting RLS read policy on source -> 0A000.
    server
        .exec(
            "CREATE COLLECTION f2_rls_src \
             (id TEXT PRIMARY KEY, owner TEXT, account_id TEXT, amount INT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create f2_rls_src");
    server
        .exec(
            "CREATE RLS POLICY f2_read_pol ON f2_rls_src FOR READ \
             USING (owner = $auth.username)",
        )
        .await
        .expect("create rls read policy");
    assert_sqlstate(
        exec_as(
            server,
            "f2_user",
            db,
            &add_sum_sql("f2_tgt", "b_rls", "f2_rls_src", "account_id", "amount"),
        )
        .await,
        "0A000",
        "source governed by read RLS policy",
    );

    // Permission tree on source restricting non-superuser caller -> 0A000.
    server
        .exec(
            "CREATE COLLECTION f2_pt_src \
             (id TEXT PRIMARY KEY, account_id TEXT, amount INT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create f2_pt_src");
    server
        .exec("CREATE COLLECTION f2_pt_grants")
        .await
        .expect("create f2_pt_grants");
    server
        .exec(
            "ALTER COLLECTION f2_pt_src SET PERMISSION_TREE = '{\
                \"resource_column\":\"id\",\
                \"graph_index\":\"f2_pt_tree\",\
                \"permission_table\":\"f2_pt_grants\"\
             }'",
        )
        .await
        .expect("set permission tree");
    assert_sqlstate(
        exec_as(
            server,
            "f2_user",
            db,
            &add_sum_sql("f2_tgt", "b_pt", "f2_pt_src", "account_id", "amount"),
        )
        .await,
        "0A000",
        "source governed by permission tree",
    );
}
