// SPDX-License-Identifier: BUSL-1.1

//! End-to-end TCP integration test for Issue #640: per-request actor JWT
//! authentication (`FID_REQUEST_AUTH = 99`) across a single pooled
//! `NativeClient` (`max_size = 1`) backed by a real `JwksRegistry` and RLS
//! policies.
//!
//! Covers:
//! - Document RPCs: `document_put_with_request_auth`,
//!   `document_get_with_request_auth`,
//!   `document_get_with_version_and_request_auth`,
//!   `document_put_if_version_with_request_auth`,
//!   `document_put_with_valid_time_and_request_auth`,
//!   `document_delete_with_request_auth`.
//! - Full-text search: `text_search_with_request_auth` (with and without
//!   `allowed_ids`).
//! - Graph RPCs: `graph_insert_edge_with_request_auth`,
//!   `graph_delete_edge_with_request_auth`,
//!   `graph_insert_edges_with_request_auth`,
//!   `graph_delete_edges_with_request_auth`,
//!   `graph_traverse_with_request_auth`,
//!   `graph_shortest_path_with_request_auth`.
//! - Pool socket stability after an RLS denial and after an expired actor JWT
//!   (`28000`).

use std::collections::HashSet;
use std::sync::Arc;

use nodedb::control::security::jwks::registry::JwksRegistry;
use nodedb_client::native::pool::PoolConfig;
use nodedb_client::{Document, NativeClient, NodeDb, Value};
use nodedb_test_support::jwks_fixture::{JwksFixture, loopback_egress, now_secs};
use nodedb_test_support::native_harness::NativeTestServer;
use nodedb_types::error::ErrorCode;
use nodedb_types::graph::Direction;
use nodedb_types::id::{EdgeId, NodeId};
use nodedb_types::protocol::{AuthMethod, EdgeWrite};
use nodedb_types::text_search::{QueryMode, TextSearchParams};

const ISSUER: &str = "https://idp.example.test";
const AUDIENCE: &str = "nodedb-native";
const TENANT_ID: u64 = 0;

fn mint_actor_jwt(fixture: &JwksFixture, sub: &str, exp_offset_secs: i64) -> String {
    let now = now_secs() as i64;
    let claims = serde_json::json!({
        "iss": ISSUER,
        "aud": AUDIENCE,
        "sub": sub,
        "tenant_id": TENANT_ID,
        "iat": now - 60,
        "exp": now + exp_offset_secs,
        "roles": ["readwrite"],
    });
    fixture.mint(&claims)
}

fn password_client(
    addr: std::net::SocketAddr,
    username: &str,
    password: &str,
    max_size: usize,
) -> NativeClient {
    let mut cfg = PoolConfig::new(
        addr.to_string(),
        AuthMethod::Password {
            username: username.into(),
            password: password.into(),
        },
    );
    cfg.max_size = max_size;
    NativeClient::new(cfg)
}

#[tokio::test]
async fn native_request_auth_rpcs_enforce_rls_and_keep_pool_healthy() {
    // 1. Spawn JWKS fixture + registry and boot NativeTestServer with it.
    let jwks = JwksFixture::spawn().await;
    let registry = JwksRegistry::init(
        jwks.auth_config(ISSUER, AUDIENCE, TENANT_ID),
        loopback_egress(),
    )
    .await
    .expect("JWKS registry must initialize");
    let server = NativeTestServer::start_with_jwks(Arc::new(registry)).await;

    // 2. Superuser setup client (password auth matches start_with_jwks).
    let admin = password_client(server.addr, "nodedb", "nodedb", 2);

    // Zero-row admin-less pool identity + actor users.
    for sql in [
        "CREATE USER pool_user WITH PASSWORD 'pool_pass' ROLE readwrite",
        "CREATE USER actor_a WITH PASSWORD 'pass_a' ROLE readwrite",
        "CREATE USER actor_b WITH PASSWORD 'pass_b' ROLE readwrite",
        // Document collection with RLS on `owner` (`CREATE RLS POLICY` enables RLS directly).
        "CREATE COLLECTION rls_docs WITH (bitemporal = true)",
        "CREATE RLS POLICY rls_docs_owner ON rls_docs FOR ALL USING (owner = $auth.username)",
        // FTS collection with RLS on `owner`.
        "CREATE COLLECTION rls_search",
        "CREATE SEARCH INDEX ON rls_search FIELDS body",
        "CREATE RLS POLICY rls_search_owner ON rls_search FOR ALL USING (owner = $auth.username)",
        // Graph overlay collection with RLS on `owner`.
        "CREATE COLLECTION rls_graph",
        "CREATE RLS POLICY rls_graph_owner ON rls_graph FOR ALL USING (owner = $auth.username)",
        // Unrestricted graph overlay collection (no RLS).
        "CREATE COLLECTION open_graph",
        // Grant pool_user and actors DML access (RLS still applies to non-superusers).
        "GRANT ALL ON DATABASE default TO pool_user",
        "GRANT ALL ON DATABASE default TO actor_a",
        "GRANT ALL ON DATABASE default TO actor_b",
    ] {
        admin
            .execute_sql(sql, &[])
            .await
            .unwrap_or_else(|e| panic!("setup SQL failed: {sql}: {e}"));
    }

    // 3. Single pooled NativeClient (max_size = 1) authenticated as zero-row pool_user.
    let pool = password_client(server.addr, "pool_user", "pool_pass", 1);

    let jwt_a = mint_actor_jwt(&jwks, "actor_a", 3600);
    let jwt_b = mint_actor_jwt(&jwks, "actor_b", 3600);
    let jwt_a_expired = mint_actor_jwt(&jwks, "actor_a", -300);

    // ── Document RPCs ──────────────────────────────────────────────────────
    let mut doc_a = Document::new("doc_a");
    doc_a.set("owner", Value::String("actor_a".into()));
    doc_a.set("val", Value::String("alpha".into()));
    pool.document_put_with_request_auth("rls_docs", doc_a.clone(), Some(&jwt_a))
        .await
        .expect("actor_a put own doc");

    let mut doc_b = Document::new("doc_b");
    doc_b.set("owner", Value::String("actor_b".into()));
    doc_b.set("val", Value::String("beta".into()));
    pool.document_put_with_request_auth("rls_docs", doc_b.clone(), Some(&jwt_b))
        .await
        .expect("actor_b put own doc");

    // Actor A reads own doc; cross-actor get returns None.
    assert!(
        pool.document_get_with_request_auth("rls_docs", "doc_a", Some(&jwt_a))
            .await
            .expect("actor_a get own doc")
            .is_some()
    );
    assert!(
        pool.document_get_with_request_auth("rls_docs", "doc_b", Some(&jwt_a))
            .await
            .expect("actor_a get actor_b doc must return None")
            .is_none()
    );

    // Versioned get + conditional put_if_version.
    let (_d, ver) = pool
        .document_get_with_version_and_request_auth("rls_docs", "doc_a", Some(&jwt_a))
        .await
        .expect("actor_a versioned get")
        .expect("doc_a must exist for actor_a");
    let mut doc_a_v2 = doc_a.clone();
    doc_a_v2.set("val", Value::String("alpha-v2".into()));
    assert!(
        pool.document_put_if_version_with_request_auth("rls_docs", doc_a_v2, ver, Some(&jwt_a))
            .await
            .expect("actor_a put_if_version own doc")
    );

    // Cross-actor write fails RLS.
    let mut forged = Document::new("doc_forged");
    forged.set("owner", Value::String("actor_b".into()));
    assert!(
        pool.document_put_with_request_auth("rls_docs", forged, Some(&jwt_a))
            .await
            .is_err(),
        "actor_a must not be able to insert a row owned by actor_b"
    );

    // Valid-time put.
    let mut doc_a_vt = Document::new("doc_a_vt");
    doc_a_vt.set("owner", Value::String("actor_a".into()));
    pool.document_put_with_valid_time_and_request_auth(
        "rls_docs",
        doc_a_vt,
        Some(1_000),
        Some(2_000),
        Some(&jwt_a),
    )
    .await
    .expect("actor_a valid-time put");

    // Delete own doc succeeds; cross-actor delete does not remove actor_b's doc.
    pool.document_delete_with_request_auth("rls_docs", "doc_a_vt", Some(&jwt_a))
        .await
        .expect("actor_a delete own doc");
    let _ = pool
        .document_delete_with_request_auth("rls_docs", "doc_b", Some(&jwt_a))
        .await;
    assert!(
        pool.document_get_with_request_auth("rls_docs", "doc_b", Some(&jwt_b))
            .await
            .expect("actor_b get own doc after actor_a delete attempt")
            .is_some(),
        "actor_b's doc must remain intact"
    );

    // ── TextSearch RPC (direct OpCode::TextSearch) ─────────────────────────
    let mut s_a = Document::new("s_a");
    s_a.set("owner", Value::String("actor_a".into()));
    s_a.set("body", Value::String("distributed hybrid database".into()));
    pool.document_put_with_request_auth("rls_search", s_a, Some(&jwt_a))
        .await
        .expect("seed s_a");

    let mut s_b = Document::new("s_b");
    s_b.set("owner", Value::String("actor_b".into()));
    s_b.set("body", Value::String("distributed hybrid database".into()));
    pool.document_put_with_request_auth("rls_search", s_b, Some(&jwt_b))
        .await
        .expect("seed s_b");

    let params = TextSearchParams {
        mode: QueryMode::And,
        fuzzy: false,
    };
    let hits = pool
        .text_search_with_request_auth(
            "rls_search",
            "body",
            "distributed",
            10,
            params,
            None,
            Some(&jwt_a),
        )
        .await
        .expect("actor_a text_search without allowed_ids");
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].id, "s_a");

    let allowed: HashSet<String> = ["s_a", "s_b"].into_iter().map(String::from).collect();
    let hits_filtered = pool
        .text_search_with_request_auth(
            "rls_search",
            "body",
            "distributed",
            10,
            params,
            Some(&allowed),
            Some(&jwt_a),
        )
        .await
        .expect("actor_a text_search with allowed_ids");
    assert_eq!(hits_filtered.len(), 1);
    assert_eq!(hits_filtered[0].id, "s_a");

    // ── Graph RPCs ─────────────────────────────────────────────────────────
    let n1 = NodeId::try_new("n1").expect("node id");
    let n2 = NodeId::try_new("n2").expect("node id");
    let n3 = NodeId::try_new("n3").expect("node id");

    let mut prop_a = Document::new("e");
    prop_a.set("owner", Value::String("actor_a".into()));
    let mut prop_b = Document::new("e");
    prop_b.set("owner", Value::String("actor_b".into()));

    let edge_a = pool
        .graph_insert_edge_with_request_auth(
            "rls_graph",
            &n1,
            &n2,
            "KNOWS",
            Some(prop_a.clone()),
            Some(&jwt_a),
        )
        .await
        .expect("actor_a insert own edge");
    assert!(
        pool.graph_insert_edge_with_request_auth(
            "rls_graph",
            &n1,
            &n3,
            "KNOWS",
            Some(prop_b.clone()),
            Some(&jwt_a)
        )
        .await
        .is_err(),
        "actor_a must not insert edge owned by actor_b"
    );

    let batch_edges = vec![EdgeWrite {
        src: n2.clone(),
        dst: n3.clone(),
        label: "KNOWS".into(),
        edge_id: String::new(),
        properties: prop_a.fields.clone(),
        valid_from_ms: None,
        valid_until_ms: None,
    }];
    pool.graph_insert_edges_with_request_auth("rls_graph", &batch_edges, Some(&jwt_a))
        .await
        .expect("actor_a batch insert own edge");

    // Traverse / shortest_path fail closed (0A000 / SQL_NOT_ENABLED) under read RLS.
    let trav_err = pool
        .graph_traverse_with_request_auth("rls_graph", &n1, 2, Direction::Out, None, Some(&jwt_a))
        .await
        .expect_err("graph_traverse must fail closed under read RLS");
    assert_eq!(
        trav_err.code(),
        ErrorCode::SQL_NOT_ENABLED,
        "expected SQL_NOT_ENABLED (0A000), got: {trav_err}"
    );

    let sp_err = pool
        .graph_shortest_path_with_request_auth("rls_graph", &n1, &n3, 3, None, Some(&jwt_a))
        .await
        .expect_err("graph_shortest_path must fail closed under read RLS");
    assert_eq!(
        sp_err.code(),
        ErrorCode::SQL_NOT_ENABLED,
        "expected SQL_NOT_ENABLED (0A000), got: {sp_err}"
    );

    // Delete edge + batch delete own edges.
    pool.graph_delete_edge_with_request_auth("rls_graph", &edge_a, Some(&jwt_a))
        .await
        .expect("actor_a delete own edge");
    let e2 = EdgeId::try_first(n2.clone(), n3.clone(), "KNOWS").expect("edge id");
    pool.graph_delete_edges_with_request_auth("rls_graph", &[e2], Some(&jwt_a))
        .await
        .expect("actor_a batch delete own edge");

    // Unrestricted graph collection succeeds with actor JWT.
    pool.graph_insert_edge_with_request_auth("open_graph", &n1, &n2, "LINKS", None, Some(&jwt_a))
        .await
        .expect("open_graph insert");
    let sub = pool
        .graph_traverse_with_request_auth("open_graph", &n1, 2, Direction::Out, None, Some(&jwt_a))
        .await
        .expect("open_graph traverse must succeed");
    assert!(!sub.nodes.is_empty());
    let path = pool
        .graph_shortest_path_with_request_auth("open_graph", &n1, &n2, 2, None, Some(&jwt_a))
        .await
        .expect("open_graph shortest_path must succeed");
    assert!(path.is_some());

    // ── Pool socket stability (max_size = 1) ───────────────────────────────
    let expired_err = pool
        .document_get_with_request_auth("rls_docs", "doc_a", Some(&jwt_a_expired))
        .await
        .expect_err("expired JWT must be rejected");
    assert_eq!(
        expired_err.code(),
        ErrorCode::AUTHENTICATION_FAILED,
        "expected AUTHENTICATION_FAILED (28000), got: {expired_err}"
    );

    // Actor B call succeeds cleanly on the exact same pooled connection.
    assert!(
        pool.document_get_with_request_auth("rls_docs", "doc_b", Some(&jwt_b))
            .await
            .expect("actor_b call after expired JWT must succeed on same pool")
            .is_some()
    );

    server.shutdown().await;
}
