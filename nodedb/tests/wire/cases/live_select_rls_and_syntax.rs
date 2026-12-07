// SPDX-License-Identifier: BUSL-1.1

//! Wire-level regression tests for `LIVE SELECT` syntax validation, quoted
//! identifier preservation, RLS / permission-tree refusals on `LIVE SELECT` and
//! `SHOW CHANGES`, primary-key column redaction refusals, and open pgwire
//! subscription halting on policy or role changes.

use std::time::Duration;

use tokio_postgres::{AsyncMessage, NoTls};

use crate::harness::TestServer;

const PASSWORD: &str = "live-select-rls-secret-91";

type QueryResult = Result<(), (Option<String>, String)>;

async fn create_user(server: &TestServer, user: &str, role: &str) {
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_select_syntax_projection_where_and_quoted_case() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION live_orders (id TEXT PRIMARY KEY, status TEXT, total INT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create live_orders");
    server
        .exec(r#"CREATE COLLECTION "MixedLiveOrders" (id TEXT PRIMARY KEY, status TEXT) WITH (engine='document_strict')"#)
        .await
        .expect("create MixedLiveOrders");

    // Projections and WHERE clauses must fail with SQLSTATE 0A000.
    for sql in [
        "LIVE SELECT id FROM live_orders",
        "LIVE SELECT id, status FROM live_orders",
        "LIVE SELECT live_orders.* FROM live_orders",
        "LIVE SELECT *, id FROM live_orders",
        "LIVE SELECT * AS a FROM live_orders",
        "LIVE SELECT * FROM live_orders WHERE status = 'open'",
    ] {
        server.expect_error(sql, "0A000").await;
    }

    // Missing projection or malformed syntax must fail with SQLSTATE 42601.
    for sql in [
        "LIVE SELECT FROM live_orders",
        "LIVE SELECT *",
        "LIVE SELECT * FROM",
        "LIVE ; SELECT * FROM live_orders",
        "LIVE INSERT INTO live_orders (id, status, total) VALUES ('1', 'open', 1)",
        "LIVE SELECT * FROM live_orders LIMIT 5",
        "LIVE SELECT * FROM live_orders ORDER BY id",
        "LIVE SELECT DISTINCT * FROM live_orders",
        r#"LIVE SELECT * FROM public.live_orders"#,
    ] {
        server.expect_error(sql, "42601").await;
    }

    // Exact `LIVE SELECT * FROM "MixedLiveOrders"` preserves quoted collection case.
    let rows = server
        .query_rows(r#"LIVE SELECT * FROM "MixedLiveOrders";"#)
        .await
        .expect("quoted LIVE SELECT should succeed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][1], "live_MixedLiveOrders");
    assert_eq!(rows[0][2], "MixedLiveOrders");
    assert_eq!(rows[0][3], "active");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_select_and_show_changes_refuse_rls_permission_trees_and_redacted_pk() {
    let server = TestServer::start().await;
    create_user(&server, "live_reader", "readwrite").await;

    // 1. Read RLS policy -> 0A000 on both LIVE SELECT and SHOW CHANGES.
    server
        .exec(
            "CREATE COLLECTION rls_live_docs (id TEXT PRIMARY KEY, owner TEXT, note TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create rls_live_docs");
    server
        .exec(
            "CREATE RLS POLICY rls_live_docs_read ON rls_live_docs FOR READ \
             USING (owner = $auth.username)",
        )
        .await
        .expect("create read rls policy");

    assert_sqlstate(
        exec_as(
            &server,
            "live_reader",
            "default",
            "LIVE SELECT * FROM rls_live_docs",
        )
        .await,
        "0A000",
        "LIVE SELECT over read RLS policy",
    );
    assert_sqlstate(
        exec_as(
            &server,
            "live_reader",
            "default",
            "SHOW CHANGES FOR rls_live_docs SINCE 0",
        )
        .await,
        "0A000",
        "SHOW CHANGES over read RLS policy",
    );

    // Write-only RLS policy does not restrict read feeds.
    server
        .exec(
            "CREATE COLLECTION write_only_rls_docs (id TEXT PRIMARY KEY, owner TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create write_only_rls_docs");
    server
        .exec(
            "CREATE RLS POLICY write_only_pol ON write_only_rls_docs FOR WRITE \
             USING (owner = $auth.username)",
        )
        .await
        .expect("create write rls policy");
    exec_as(
        &server,
        "live_reader",
        "default",
        "LIVE SELECT * FROM write_only_rls_docs",
    )
    .await
    .expect("write-only RLS must allow LIVE SELECT");

    // 2. Permission tree -> 0A000 on both LIVE SELECT and SHOW CHANGES.
    server
        .exec(
            "CREATE COLLECTION pt_live_docs (id TEXT PRIMARY KEY, title TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create pt_live_docs");
    server
        .exec("CREATE COLLECTION pt_live_grants")
        .await
        .expect("create pt_live_grants");
    server
        .exec(
            "ALTER COLLECTION pt_live_docs SET PERMISSION_TREE = '{\
                \"resource_column\":\"id\",\
                \"graph_index\":\"pt_live_tree\",\
                \"permission_table\":\"pt_live_grants\"\
             }'",
        )
        .await
        .expect("set permission tree");

    assert_sqlstate(
        exec_as(
            &server,
            "live_reader",
            "default",
            "LIVE SELECT * FROM pt_live_docs",
        )
        .await,
        "0A000",
        "LIVE SELECT over permission tree",
    );
    assert_sqlstate(
        exec_as(
            &server,
            "live_reader",
            "default",
            "SHOW CHANGES FOR pt_live_docs SINCE 0",
        )
        .await,
        "0A000",
        "SHOW CHANGES over permission tree",
    );

    // 3. Redacted primary key -> 0A000, while non-PK redaction stays allowed.
    server
        .exec(
            "CREATE COLLECTION pk_redacted_docs (id TEXT PRIMARY KEY, ssn TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create pk_redacted_docs");
    server
        .exec(
            "CREATE REDACTION POLICY doc_non_pk_mask ON pk_redacted_docs \
             FOR ROLE readwrite (ssn MASK '***')",
        )
        .await
        .expect("create non-PK redaction policy");
    exec_as(
        &server,
        "live_reader",
        "default",
        "LIVE SELECT * FROM pk_redacted_docs",
    )
    .await
    .expect("non-PK redaction must allow LIVE SELECT");
    exec_as(
        &server,
        "live_reader",
        "default",
        "SHOW CHANGES FOR pk_redacted_docs SINCE 0",
    )
    .await
    .expect("non-PK redaction must allow SHOW CHANGES");

    server
        .exec("DROP REDACTION POLICY ON pk_redacted_docs FOR ROLE readwrite")
        .await
        .expect("drop non-PK redaction policy");
    server
        .exec(
            "CREATE REDACTION POLICY doc_pk_mask ON pk_redacted_docs \
             FOR ROLE readwrite (id MASK '***')",
        )
        .await
        .expect("create PK redaction policy");
    assert_sqlstate(
        exec_as(
            &server,
            "live_reader",
            "default",
            "LIVE SELECT * FROM pk_redacted_docs",
        )
        .await,
        "0A000",
        "LIVE SELECT over redacted document PK",
    );
    assert_sqlstate(
        exec_as(
            &server,
            "live_reader",
            "default",
            "SHOW CHANGES FOR pk_redacted_docs SINCE 0",
        )
        .await,
        "0A000",
        "SHOW CHANGES over redacted document PK",
    );

    // Key-value built-in `key` primary key redaction must also refuse.
    server
        .exec(
            "CREATE COLLECTION kv_pk_redacted (key TEXT PRIMARY KEY, val TEXT) WITH (engine='kv')",
        )
        .await
        .expect("create kv_pk_redacted");
    server
        .exec(
            "CREATE REDACTION POLICY kv_pk_mask ON kv_pk_redacted \
             FOR ROLE readwrite (key MASK '***')",
        )
        .await
        .expect("create KV PK redaction policy");
    assert_sqlstate(
        exec_as(
            &server,
            "live_reader",
            "default",
            "LIVE SELECT * FROM kv_pk_redacted",
        )
        .await,
        "0A000",
        "LIVE SELECT over redacted KV PK",
    );
    assert_sqlstate(
        exec_as(
            &server,
            "live_reader",
            "default",
            "SHOW CHANGES FOR kv_pk_redacted SINCE 0",
        )
        .await,
        "0A000",
        "SHOW CHANGES over redacted KV PK",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pgwire_open_live_subscription_halts_when_read_policy_is_added() {
    let server = TestServer::start().await;
    create_user(&server, "pg_live_reader", "readwrite").await;

    server
        .exec(
            "CREATE COLLECTION pg_live_docs (id TEXT PRIMARY KEY, owner TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create pg_live_docs");

    let conn_str = format!(
        "host=127.0.0.1 port={} user=pg_live_reader password={} dbname=default",
        server.pg_port, PASSWORD
    );
    let (client, mut connection) = tokio_postgres::connect(&conn_str, NoTls)
        .await
        .expect("connect reader");

    let (notif_tx, mut notif_rx) = tokio::sync::mpsc::unbounded_channel();
    let conn_task = tokio::spawn(async move {
        loop {
            match futures::future::poll_fn(|cx| connection.poll_message(cx)).await {
                Some(Ok(AsyncMessage::Notification(n))) => {
                    let _ = notif_tx.send(n.payload().to_string());
                }
                Some(Ok(_)) => {}
                Some(Err(_)) | None => break,
            }
        }
    });

    client
        .simple_query("LIVE SELECT * FROM pg_live_docs")
        .await
        .expect("subscribe LIVE SELECT");

    // First write arrives cleanly as a NotificationResponse on next query drain.
    server
        .exec("INSERT INTO pg_live_docs (id, owner) VALUES ('d1', 'alice')")
        .await
        .expect("insert d1");
    client.simple_query("SELECT 1").await.expect("drain d1");

    let first = tokio::time::timeout(Duration::from_secs(2), notif_rx.recv())
        .await
        .expect("timed out awaiting d1 notification")
        .expect("notification channel closed");
    assert!(first.contains("d1"), "expected d1 payload, got: {first}");

    // Install a read RLS policy while the subscription stays open, then write d2.
    server
        .exec(
            "CREATE RLS POLICY pg_live_docs_rls ON pg_live_docs FOR READ \
             USING (owner = $auth.username)",
        )
        .await
        .expect("create read rls policy");
    server
        .exec("INSERT INTO pg_live_docs (id, owner) VALUES ('d2', 'alice')")
        .await
        .expect("insert d2");

    // Subsequent drains must halt the subscription instead of leaking d2.
    client
        .simple_query("SELECT 1")
        .await
        .expect("drain after RLS should still execute SELECT 1");
    let leaked = tokio::time::timeout(Duration::from_millis(200), notif_rx.recv()).await;
    assert!(
        leaked.is_err(),
        "open pgwire LIVE SELECT must halt on read RLS policy and never deliver d2: {leaked:?}"
    );

    drop(client);
    conn_task.abort();
}
