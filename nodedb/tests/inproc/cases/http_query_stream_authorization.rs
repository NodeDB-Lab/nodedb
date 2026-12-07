// SPDX-License-Identifier: BUSL-1.1

//! Authorization parity for lazy NDJSON HTTP SQL queries.

use std::sync::Arc;
use std::time::Duration;

use nodedb::config::auth::AuthMode;
use nodedb::control::security::apikey::CreateKeyParams;
use nodedb::control::security::identity::{Permission, Role};
use nodedb::control::security::permission::collection_target;
use nodedb::control::state::SharedState;
use nodedb::types::{DatabaseId, TenantId};
use nodedb_test_support::pgwire_harness::TestServer;

struct AuthenticatedHttpEndpoint {
    local_addr: std::net::SocketAddr,
    _server: tokio::task::JoinHandle<()>,
}

async fn start_authenticated_http(shared: Arc<SharedState>) -> AuthenticatedHttpEndpoint {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind authenticated HTTP listener");
    let local_addr = listener.local_addr().expect("authenticated HTTP address");
    let (bus, _) = nodedb::control::shutdown::ShutdownBus::new(Arc::clone(&shared.shutdown));
    let handle = tokio::spawn(async move {
        nodedb::control::server::http::server::run_with_listener(
            listener,
            shared,
            AuthMode::Password,
            None,
            bus,
        )
        .await
        .expect("authenticated HTTP server");
    });
    tokio::time::sleep(Duration::from_millis(40)).await;

    AuthenticatedHttpEndpoint {
        local_addr,
        _server: handle,
    }
}

fn create_api_key(shared: &SharedState, username: &str, roles: Vec<Role>) -> String {
    let user_id = shared
        .credentials
        .create_service_account(username, TenantId::new(1), roles, vec![DatabaseId::DEFAULT])
        .expect("create database-scoped service account");
    shared
        .api_keys
        .create_key(
            CreateKeyParams {
                username,
                user_id,
                tenant_id: TenantId::new(1),
                expires_secs: 0,
                scope: vec![],
                accessible_databases: vec![DatabaseId::DEFAULT],
            },
            Some(shared.credentials.catalog()),
        )
        .expect("create API key")
}

async fn post_query(
    http: &AuthenticatedHttpEndpoint,
    token: &str,
    path: &str,
    sql: &str,
) -> reqwest::Response {
    reqwest::Client::new()
        .post(format!("http://{}{}", http.local_addr, path))
        .header("Authorization", format!("Bearer {token}"))
        .json(&serde_json::json!({"sql": sql}))
        .send()
        .await
        .expect("POST authenticated streaming query")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn query_stream_rejects_database_outside_api_key_scope_before_lazy_execution() {
    let srv = TestServer::start().await;
    srv.exec("CREATE DATABASE private_stream_db")
        .await
        .expect("create inaccessible database");
    srv.exec("USE DATABASE private_stream_db")
        .await
        .expect("switch to inaccessible database as superuser");
    srv.exec("CREATE COLLECTION private_rows")
        .await
        .expect("create private collection");
    srv.exec("INSERT INTO private_rows { id: 'secret', value: 7 }")
        .await
        .expect("seed private collection");
    srv.exec("USE DATABASE default")
        .await
        .expect("return to default database");

    let token = create_api_key(&srv.shared, "http_stream_reader", vec![Role::ReadOnly]);
    let http = start_authenticated_http(Arc::clone(&srv.shared)).await;
    let response = post_query(
        &http,
        &token,
        "/v1/query/stream?database=private_stream_db",
        "SELECT * FROM private_rows",
    )
    .await;

    assert_eq!(
        response.status(),
        reqwest::StatusCode::FORBIDDEN,
        "NDJSON authorization must reject the database before opening a lazy result stream"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn query_stream_rejects_system_catalog_for_non_superuser() {
    let srv = TestServer::start().await;
    let token = create_api_key(
        &srv.shared,
        "http_stream_catalog_reader",
        vec![Role::ReadOnly],
    );
    let http = start_authenticated_http(Arc::clone(&srv.shared)).await;

    let response = post_query(
        &http,
        &token,
        "/v1/query/stream",
        "SELECT * FROM _system.audit_log",
    )
    .await;

    assert_eq!(
        response.status(),
        reqwest::StatusCode::FORBIDDEN,
        "system catalog access must be denied before NDJSON materialization or streaming"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn query_stream_rejects_join_when_only_one_collection_is_granted() {
    let srv = TestServer::start().await;
    srv.exec("CREATE COLLECTION granted_join_rows")
        .await
        .expect("create granted join collection");
    srv.exec("CREATE COLLECTION denied_join_rows")
        .await
        .expect("create denied join collection");
    srv.exec("INSERT INTO granted_join_rows { id: 'shared', value: 1 }")
        .await
        .expect("seed granted join collection");
    srv.exec("INSERT INTO denied_join_rows { id: 'shared', secret: 2 }")
        .await
        .expect("seed denied join collection");

    let username = "http_partial_join_reader";
    let token = create_api_key(
        &srv.shared,
        username,
        vec![Role::Custom("http_partial_join_role".into())],
    );
    srv.shared
        .permissions
        .grant(
            &collection_target(DatabaseId::DEFAULT, TenantId::new(1), "granted_join_rows"),
            &format!("user:{username}"),
            Permission::Read,
            "nodedb",
            Some(srv.shared.credentials.catalog()),
        )
        .expect("grant only the left join collection");
    let http = start_authenticated_http(Arc::clone(&srv.shared)).await;
    let response = post_query(
        &http,
        &token,
        "/v1/query/stream",
        "SELECT g.id FROM granted_join_rows g JOIN denied_join_rows d ON g.id = d.id",
    )
    .await;

    assert_eq!(
        response.status(),
        reqwest::StatusCode::FORBIDDEN,
        "every collection referenced by a multi-resource plan must be authorized"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn query_stream_rejects_collection_without_permission() {
    let srv = TestServer::start().await;
    srv.exec("CREATE COLLECTION denied_stream_rows")
        .await
        .expect("create denied collection");
    srv.exec("INSERT INTO denied_stream_rows { id: 'hidden', value: 11 }")
        .await
        .expect("seed denied collection");

    let token = create_api_key(
        &srv.shared,
        "http_ungranted_reader",
        vec![Role::Custom("http_ungranted_role".into())],
    );
    let http = start_authenticated_http(Arc::clone(&srv.shared)).await;
    let response = post_query(
        &http,
        &token,
        "/v1/query/stream",
        "SELECT * FROM denied_stream_rows",
    )
    .await;

    assert_eq!(
        response.status(),
        reqwest::StatusCode::FORBIDDEN,
        "an unauthorized lazy scan must fail before response headers are committed"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn change_stream_consumption_requires_read_on_its_source_collection() {
    let srv = TestServer::start().await;
    srv.exec("CREATE COLLECTION protected_stream_rows")
        .await
        .expect("create protected stream source");
    srv.exec("CREATE CHANGE STREAM protected_stream ON protected_stream_rows")
        .await
        .expect("create protected change stream");
    srv.exec("CREATE CONSUMER GROUP protected_group ON protected_stream")
        .await
        .expect("create consumer group for protected stream");

    let username = "http_change_stream_reader";
    let token = create_api_key(
        &srv.shared,
        username,
        vec![Role::Custom("http_change_stream_reader_role".into())],
    );
    let http = start_authenticated_http(Arc::clone(&srv.shared)).await;
    let client = reqwest::Client::new();

    let poll = client
        .get(format!(
            "http://{}/v1/streams/protected_stream/poll?group=protected_group",
            http.local_addr
        ))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await
        .expect("poll protected change stream");
    assert_eq!(
        poll.status(),
        reqwest::StatusCode::FORBIDDEN,
        "a valid stream and group must not expose a source collection without Read"
    );

    let sse = client
        .get(format!(
            "http://{}/v1/streams/protected_stream/events?group=protected_group",
            http.local_addr
        ))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await
        .expect("open protected change stream SSE");
    assert_eq!(
        sse.status(),
        reqwest::StatusCode::FORBIDDEN,
        "SSE must reject before opening a consumer assignment"
    );
    assert_eq!(
        srv.shared.consumer_assignments.consumer_count(
            DatabaseId::DEFAULT,
            1,
            "protected_stream",
            "protected_group",
        ),
        0,
        "a denied SSE request must not claim a consumer assignment"
    );

    let stream_select = post_query(
        &http,
        &token,
        "/v1/query",
        "SELECT * FROM STREAM protected_stream CONSUMER GROUP protected_group LIMIT 1",
    )
    .await;
    assert_eq!(
        stream_select.status(),
        reqwest::StatusCode::FORBIDDEN,
        "protocol-neutral stream selection must not expose a source collection without Read"
    );

    srv.shared
        .permissions
        .grant(
            &collection_target(
                DatabaseId::DEFAULT,
                TenantId::new(1),
                "protected_stream_rows",
            ),
            &format!("user:{username}"),
            Permission::Read,
            "nodedb",
            Some(srv.shared.credentials.catalog()),
        )
        .expect("grant source collection Read");
    let allowed_poll = client
        .get(format!(
            "http://{}/v1/streams/protected_stream/poll?group=protected_group",
            http.local_addr
        ))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await
        .expect("poll source-authorized change stream");
    assert_eq!(
        allowed_poll.status(),
        reqwest::StatusCode::OK,
        "Read on the source collection must permit stream consumption"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn query_stream_rejects_write_without_permission_or_mutation() {
    let srv = TestServer::start().await;
    srv.exec("CREATE COLLECTION denied_stream_writes")
        .await
        .expect("create denied write collection");
    let token = create_api_key(
        &srv.shared,
        "http_ungranted_writer",
        vec![Role::Custom("http_ungranted_writer_role".into())],
    );
    let http = start_authenticated_http(Arc::clone(&srv.shared)).await;
    let response = post_query(
        &http,
        &token,
        "/v1/query/stream",
        "INSERT INTO denied_stream_writes { id: 'forbidden', value: 19 }",
    )
    .await;
    let rows = srv
        .query_text("SELECT id FROM denied_stream_writes")
        .await
        .expect("query denied write collection");

    assert!(
        rows.is_empty(),
        "an unauthorized NDJSON write must not mutate the collection: {rows:?}"
    );
    assert_eq!(
        response.status(),
        reqwest::StatusCode::FORBIDDEN,
        "NDJSON writes require an explicit write permission before dispatch"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stream_consumption_refuses_read_rls_permission_tree_and_redacted_pk() {
    use nodedb::control::security::predicate::{CompareOp, PredicateValue, RlsPredicate};
    use nodedb::control::security::rls::{PolicyType, RlsPolicy};

    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION policed_stream_src (id TEXT PRIMARY KEY, owner TEXT, ssn TEXT) \
         WITH (engine='document_strict')",
    )
    .await
    .expect("create policed_stream_src");
    srv.exec("CREATE CHANGE STREAM policed_src_stream ON policed_stream_src")
        .await
        .expect("create policed_src_stream");
    srv.exec("CREATE CONSUMER GROUP policed_src_group ON policed_src_stream")
        .await
        .expect("create consumer group");

    srv.exec(
        "CREATE COLLECTION pt_stream_src (id TEXT PRIMARY KEY, title TEXT) \
         WITH (engine='document_strict')",
    )
    .await
    .expect("create pt_stream_src");
    srv.exec("CREATE COLLECTION pt_stream_grants")
        .await
        .expect("create pt_stream_grants");
    srv.exec(
        "ALTER COLLECTION pt_stream_src SET PERMISSION_TREE = '{\
            \"resource_column\":\"id\",\
            \"graph_index\":\"pt_stream_tree\",\
            \"permission_table\":\"pt_stream_grants\"\
         }'",
    )
    .await
    .expect("set permission tree");
    srv.exec("CREATE CHANGE STREAM pt_src_stream ON pt_stream_src")
        .await
        .expect("create pt_src_stream");
    srv.exec("CREATE CONSUMER GROUP pt_src_group ON pt_src_stream")
        .await
        .expect("create pt_src_group");

    srv.exec("CREATE CHANGE STREAM wild_policed_stream ON *")
        .await
        .expect("create wildcard stream");
    srv.exec("CREATE CONSUMER GROUP wild_policed_group ON wild_policed_stream")
        .await
        .expect("create wildcard consumer group");

    srv.shared
        .rls
        .create_policy(RlsPolicy {
            name: "policed_src_read".into(),
            collection: "policed_stream_src".into(),
            display_collection: "policed_stream_src".into(),
            tenant_id: 1,
            policy_type: PolicyType::Read,
            compiled_predicate: Some(RlsPredicate::Compare {
                field: "owner".into(),
                op: CompareOp::Eq,
                value: PredicateValue::AuthRef("username".into()),
            }),
            mode: Default::default(),
            on_deny: Default::default(),
            enabled: true,
            created_by: "nodedb".into(),
            created_at: 0,
        })
        .expect("install read RLS policy");

    let token = create_api_key(
        &srv.shared,
        "http_policy_stream_reader",
        vec![Role::ReadOnly],
    );
    let http = start_authenticated_http(Arc::clone(&srv.shared)).await;
    let client = reqwest::Client::new();

    for path in [
        "/v1/streams/policed_src_stream/poll?group=policed_src_group",
        "/v1/streams/policed_src_stream/events?group=policed_src_group",
        "/v1/streams/pt_src_stream/poll?group=pt_src_group",
        "/v1/streams/pt_src_stream/events?group=pt_src_group",
        "/v1/streams/wild_policed_stream/poll?group=wild_policed_group",
    ] {
        let resp = client
            .get(format!("http://{}{}", http.local_addr, path))
            .header("Authorization", format!("Bearer {token}"))
            .send()
            .await
            .expect("GET policed stream");
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::NOT_IMPLEMENTED,
            "{path} must return 501 Not Implemented over read RLS/permission tree"
        );
    }

    let select_stream_err = post_query(
        &http,
        &token,
        "/v1/query",
        "SELECT * FROM STREAM policed_src_stream CONSUMER GROUP policed_src_group LIMIT 1",
    )
    .await;
    assert_eq!(
        select_stream_err.status(),
        reqwest::StatusCode::NOT_IMPLEMENTED,
        "SELECT * FROM STREAM over read RLS policy must fail with 501 (0A000)"
    );

    // Non-PK redaction permits polling, whereas PK redaction refuses with 501.
    srv.exec(
        "CREATE COLLECTION pk_redact_stream_src (id TEXT PRIMARY KEY, ssn TEXT) \
         WITH (engine='document_strict')",
    )
    .await
    .expect("create pk_redact_stream_src");
    srv.exec("CREATE CHANGE STREAM pk_redact_stream ON pk_redact_stream_src")
        .await
        .expect("create pk_redact_stream");
    srv.exec("CREATE CONSUMER GROUP pk_redact_group ON pk_redact_stream")
        .await
        .expect("create pk_redact_group");
    srv.exec(
        "CREATE REDACTION POLICY stream_non_pk_mask ON pk_redact_stream_src \
         FOR ROLE readonly (ssn MASK '***')",
    )
    .await
    .expect("create non-PK mask");

    let ok_poll = client
        .get(format!(
            "http://{}/v1/streams/pk_redact_stream/poll?group=pk_redact_group",
            http.local_addr
        ))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await
        .expect("poll with non-PK redaction");
    assert_eq!(ok_poll.status(), reqwest::StatusCode::OK);

    srv.exec("DROP REDACTION POLICY ON pk_redact_stream_src FOR ROLE readonly")
        .await
        .expect("drop non-PK mask");
    srv.exec(
        "CREATE REDACTION POLICY stream_pk_mask ON pk_redact_stream_src \
         FOR ROLE readonly (id MASK '***')",
    )
    .await
    .expect("create PK mask");
    let refused_poll = client
        .get(format!(
            "http://{}/v1/streams/pk_redact_stream/poll?group=pk_redact_group",
            http.local_addr
        ))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await
        .expect("poll with PK redaction");
    assert_eq!(refused_poll.status(), reqwest::StatusCode::NOT_IMPLEMENTED);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn open_cdc_and_stream_sse_feeds_halt_when_read_policy_is_added() {
    use nodedb::control::change_stream::ReplayStart;

    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION live_sse_docs (id TEXT PRIMARY KEY, owner TEXT) \
         WITH (engine='document_strict')",
    )
    .await
    .expect("create live_sse_docs");
    srv.exec("CREATE CHANGE STREAM live_sse_stream ON live_sse_docs")
        .await
        .expect("create live_sse_stream");
    srv.exec("CREATE CONSUMER GROUP live_sse_group ON live_sse_stream")
        .await
        .expect("create live_sse_group");
    srv.exec("INSERT INTO live_sse_docs (id, owner) VALUES ('first-doc', 'alice')")
        .await
        .expect("insert first-doc");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while srv
        .shared
        .change_stream
        .query_changes(
            TenantId::new(1),
            Some("live_sse_docs"),
            ReplayStart::Timestamp(0),
            1,
        )
        .expect("query cdc")
        .events
        .is_empty()
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "CDC event not settled"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let token = create_api_key(&srv.shared, "sse_live_reader", vec![Role::ReadOnly]);
    let http = start_authenticated_http(Arc::clone(&srv.shared)).await;
    let client = reqwest::Client::new();

    // Open CDC SSE stream and verify first-doc replays cleanly.
    let mut cdc_resp = client
        .get(format!(
            "http://{}/v1/cdc/live_sse_docs?since_ms=0",
            http.local_addr
        ))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await
        .expect("open CDC SSE stream");
    assert_eq!(cdc_resp.status(), reqwest::StatusCode::OK);
    let first_cdc = tokio::time::timeout(Duration::from_secs(2), cdc_resp.chunk())
        .await
        .expect("CDC initial chunk timeout")
        .expect("CDC stream error")
        .expect("CDC stream ended prematurely");
    let first_cdc_text = std::str::from_utf8(&first_cdc).expect("utf8");
    assert!(
        first_cdc_text.contains("first-doc"),
        "expected first-doc on open CDC SSE: {first_cdc_text}"
    );

    // Open Stream SSE feed (already has first-doc or catches up cleanly).
    let mut stream_resp = client
        .get(format!(
            "http://{}/v1/streams/live_sse_stream/events?group=live_sse_group",
            http.local_addr
        ))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await
        .expect("open stream SSE");
    assert_eq!(stream_resp.status(), reqwest::StatusCode::OK);
    let first_stream = tokio::time::timeout(Duration::from_secs(3), stream_resp.chunk())
        .await
        .expect("stream SSE initial chunk timeout")
        .expect("stream SSE error")
        .expect("stream SSE ended prematurely");
    let first_stream_text = std::str::from_utf8(&first_stream).expect("utf8");
    assert!(
        first_stream_text.contains("first-doc"),
        "expected first-doc on open stream SSE: {first_stream_text}"
    );

    // Add read RLS policy while both SSE streams stay open, then insert second-doc.
    srv.exec(
        "CREATE RLS POLICY live_sse_guard ON live_sse_docs FOR READ \
         USING (owner = $auth.username)",
    )
    .await
    .expect("create live_sse_guard");
    srv.exec("INSERT INTO live_sse_docs (id, owner) VALUES ('second-doc', 'alice')")
        .await
        .expect("insert second-doc");

    // CDC SSE must halt with an `error` event and never deliver second-doc.
    let mut cdc_tail = String::new();
    let _ = tokio::time::timeout(Duration::from_secs(3), async {
        while let Ok(Some(bytes)) = cdc_resp.chunk().await {
            cdc_tail.push_str(&String::from_utf8_lossy(&bytes));
        }
    })
    .await;
    assert!(
        cdc_tail.contains("event: error") && !cdc_tail.contains("second-doc"),
        "open CDC SSE must emit error and halt without leaking second-doc: {cdc_tail}"
    );

    // Stream SSE must emit `error`, halt, drop its consumer assignment, and not deliver second-doc.
    let mut stream_tail = String::new();
    let _ = tokio::time::timeout(Duration::from_secs(3), async {
        while let Ok(Some(bytes)) = stream_resp.chunk().await {
            stream_tail.push_str(&String::from_utf8_lossy(&bytes));
        }
    })
    .await;
    assert!(
        stream_tail.contains("event: error") && !stream_tail.contains("second-doc"),
        "open stream SSE must emit error and halt without leaking second-doc: {stream_tail}"
    );
    for _ in 0..20 {
        if srv.shared.consumer_assignments.consumer_count(
            DatabaseId::DEFAULT,
            1,
            "live_sse_stream",
            "live_sse_group",
        ) == 0
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        srv.shared.consumer_assignments.consumer_count(
            DatabaseId::DEFAULT,
            1,
            "live_sse_stream",
            "live_sse_group",
        ),
        0,
        "halted stream SSE must release its consumer assignment"
    );
}
