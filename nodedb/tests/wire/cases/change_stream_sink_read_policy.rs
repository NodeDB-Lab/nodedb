// SPDX-License-Identifier: BUSL-1.1

//! Wire-level tests for external CDC sink (webhook and Kafka) create-time
//! enforcement over read RLS policies and permission trees (`0A000`).

use crate::harness::TestServer;

const PASSWORD: &str = "sink-policy-secret-42";

type QueryResult = Result<(), (Option<String>, String)>;

async fn create_tenant_admin(server: &TestServer, user: &str) {
    server
        .exec(&format!(
            "CREATE USER {user} WITH PASSWORD '{PASSWORD}' ROLE tenant_admin"
        ))
        .await
        .unwrap_or_else(|e| panic!("create tenant_admin {user}: {e}"));
}

async fn exec_as(server: &TestServer, user: &str, sql: &str) -> QueryResult {
    let (client, handle) = server
        .connect_as_database(user, PASSWORD, "default")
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
async fn webhook_and_kafka_sinks_refuse_read_policy_and_allow_unpoliced_or_sinkless() {
    let server = TestServer::start().await;
    create_tenant_admin(&server, "sink_admin").await;

    server
        .exec(
            "CREATE COLLECTION sink_rls_docs (id TEXT PRIMARY KEY, owner TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create sink_rls_docs");
    server
        .exec(
            "CREATE RLS POLICY sink_rls_read ON sink_rls_docs FOR READ \
             USING (owner = $auth.username)",
        )
        .await
        .expect("create read rls policy");

    // 1. Single-collection webhook and Kafka sinks refused (0A000) over read policy.
    assert_sqlstate(
        exec_as(
            &server,
            "sink_admin",
            "CREATE CHANGE STREAM wh_over_rls ON sink_rls_docs \
             WITH (URL = 'https://hooks.example.com/hook')",
        )
        .await,
        "0A000",
        "webhook sink over read RLS policy",
    );
    assert_sqlstate(
        exec_as(
            &server,
            "sink_admin",
            "CREATE CHANGE STREAM kf_over_rls ON sink_rls_docs \
             WITH (DELIVERY = 'kafka', BROKERS = 'kafka.example.com:9092', TOPIC = 'rls_cdc')",
        )
        .await,
        "0A000",
        "kafka sink over read RLS policy",
    );

    // 2. Wildcard `*` webhook and Kafka sinks refused (0A000) when tenant has any read policy.
    assert_sqlstate(
        exec_as(
            &server,
            "sink_admin",
            "CREATE CHANGE STREAM wh_wild ON * WITH (URL = 'https://hooks.example.com/hook')",
        )
        .await,
        "0A000",
        "wildcard webhook sink when tenant has read RLS policy",
    );
    server
        .expect_error(
            "CREATE CHANGE STREAM kf_wild_super ON * \
             WITH (DELIVERY = 'kafka', BROKERS = 'kafka.example.com:9092', TOPIC = 'wild_cdc')",
            "0A000",
        )
        .await;

    // 3. Stream WITHOUT external sink over the policed collection is allowed.
    exec_as(
        &server,
        "sink_admin",
        "CREATE CHANGE STREAM plain_over_rls ON sink_rls_docs",
    )
    .await
    .expect("sinkless change stream over read RLS policy must be allowed");

    // 4. Sinks over unpoliced collection (and write-only RLS collection) are allowed.
    server
        .exec(
            "CREATE COLLECTION sink_clean_docs (id TEXT PRIMARY KEY, note TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create sink_clean_docs");
    server
        .exec(
            "CREATE COLLECTION sink_write_rls_docs (id TEXT PRIMARY KEY, owner TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create sink_write_rls_docs");
    server
        .exec(
            "CREATE RLS POLICY sink_write_only ON sink_write_rls_docs FOR WRITE \
             USING (owner = $auth.username)",
        )
        .await
        .expect("create write-only policy");

    exec_as(
        &server,
        "sink_admin",
        "CREATE CHANGE STREAM wh_clean ON sink_clean_docs \
         WITH (URL = 'https://hooks.example.com/hook')",
    )
    .await
    .expect("webhook sink on unpoliced collection must succeed");
    exec_as(
        &server,
        "sink_admin",
        "CREATE CHANGE STREAM kf_write_only ON sink_write_rls_docs \
         WITH (DELIVERY = 'kafka', BROKERS = 'kafka.example.com:9092', TOPIC = 'clean_cdc')",
    )
    .await
    .expect("kafka sink on write-only RLS collection must succeed");

    for s in ["plain_over_rls", "wh_clean", "kf_write_only"] {
        server
            .exec(&format!("DROP CHANGE STREAM {s}"))
            .await
            .expect("cleanup change stream");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn webhook_and_kafka_sinks_refuse_permission_trees() {
    let server = TestServer::start().await;
    create_tenant_admin(&server, "pt_sink_admin").await;

    server
        .exec(
            "CREATE COLLECTION pt_sink_src (id TEXT PRIMARY KEY, title TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create pt_sink_src");
    server
        .exec("CREATE COLLECTION pt_sink_grants")
        .await
        .expect("create pt_sink_grants");
    server
        .exec(
            "ALTER COLLECTION pt_sink_src SET PERMISSION_TREE = '{\
                \"resource_column\":\"id\",\
                \"graph_index\":\"pt_sink_tree\",\
                \"permission_table\":\"pt_sink_grants\"\
             }'",
        )
        .await
        .expect("set permission tree");

    assert_sqlstate(
        exec_as(
            &server,
            "pt_sink_admin",
            "CREATE CHANGE STREAM wh_over_pt ON pt_sink_src \
             WITH (URL = 'https://hooks.example.com/hook')",
        )
        .await,
        "0A000",
        "webhook sink over permission tree",
    );
    assert_sqlstate(
        exec_as(
            &server,
            "pt_sink_admin",
            "CREATE CHANGE STREAM kf_over_pt ON pt_sink_src \
             WITH (DELIVERY = 'kafka', BROKERS = 'kafka.example.com:9092', TOPIC = 'pt_cdc')",
        )
        .await,
        "0A000",
        "kafka sink over permission tree",
    );
    server
        .expect_error(
            "CREATE CHANGE STREAM wh_wild_pt ON * WITH (URL = 'https://hooks.example.com/hook')",
            "0A000",
        )
        .await;

    // Sinkless stream over permission-tree source succeeds (consumers gated per request).
    exec_as(
        &server,
        "pt_sink_admin",
        "CREATE CHANGE STREAM plain_over_pt ON pt_sink_src",
    )
    .await
    .expect("sinkless stream over permission tree must succeed");
}
