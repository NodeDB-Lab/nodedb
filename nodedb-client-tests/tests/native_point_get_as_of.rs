// SPDX-License-Identifier: BUSL-1.1

//! End-to-end TCP integration test for Issue #641: `OpCode::PointGetAsOf`
//! (`0xA1`) with `FID_AS_OF_MS = 101`, `FID_VALID_AT_MS = 102`, statement-cut
//! pinning, bitemporal validation, and pooled `FID_REQUEST_AUTH = 99`.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use nodedb::control::security::jwks::registry::JwksRegistry;
use nodedb_client::native::pool::PoolConfig;
use nodedb_client::{Document, NativeClient, NodeDb, Value};
use nodedb_test_support::jwks_fixture::{JwksFixture, loopback_egress, now_secs};
use nodedb_test_support::native_harness::NativeTestServer;
use nodedb_types::protocol::AuthMethod;

const ISSUER: &str = "https://idp.example.test";
const AUDIENCE: &str = "nodedb-native";
const TENANT_ID: u64 = 0;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_millis() as i64
}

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
async fn native_point_get_as_of_bitemporal_and_request_auth() {
    let jwks = JwksFixture::spawn().await;
    let registry = JwksRegistry::init(
        jwks.auth_config(ISSUER, AUDIENCE, TENANT_ID),
        loopback_egress(),
    )
    .await
    .expect("init jwks registry");
    let server = NativeTestServer::start_with_jwks(Arc::new(registry)).await;
    let addr = server.addr;

    let admin = password_client(addr, "nodedb", "nodedb", 2);
    for sql in [
        "CREATE USER pool_user WITH PASSWORD 'pool_pass' ROLE readwrite",
        "CREATE USER actor_a WITH PASSWORD 'pass_a' ROLE readwrite",
        "CREATE USER actor_b WITH PASSWORD 'pass_b' ROLE readwrite",
        "CREATE COLLECTION bi_docs WITH (bitemporal = true)",
        "CREATE COLLECTION plain_docs",
        "CREATE RLS POLICY owner_rls ON bi_docs FOR ALL USING (owner = $auth.username)",
        "GRANT ALL ON DATABASE default TO pool_user",
        "GRANT ALL ON DATABASE default TO actor_a",
        "GRANT ALL ON DATABASE default TO actor_b",
    ] {
        admin
            .execute_sql(sql, &[])
            .await
            .unwrap_or_else(|e| panic!("setup SQL failed: {sql}: {e}"));
    }

    let actor_a = mint_actor_jwt(&jwks, "actor_a", 300);
    let actor_b = mint_actor_jwt(&jwks, "actor_b", 300);
    let pool = password_client(addr, "pool_user", "pool_pass", 1);

    let before_t1 = now_ms() - 5_000;
    let vt_start = 1_700_000_000_000i64;
    let vt_end = 1_700_000_100_000i64;

    let mut v1 = Document::new("d1");
    v1.set("owner", Value::String("actor_a".into()));
    v1.set("val", Value::String("v1".into()));
    pool.document_put_with_valid_time_and_request_auth(
        "bi_docs",
        v1,
        Some(vt_start),
        Some(vt_end),
        Some(&actor_a),
    )
    .await
    .expect("put v1");

    tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    let t1 = now_ms();
    tokio::time::sleep(std::time::Duration::from_millis(25)).await;

    let mut v2 = Document::new("d1");
    v2.set("owner", Value::String("actor_a".into()));
    v2.set("val", Value::String("v2".into()));
    pool.document_put_with_valid_time_and_request_auth(
        "bi_docs",
        v2,
        Some(vt_start),
        Some(vt_end),
        Some(&actor_a),
    )
    .await
    .expect("put v2");

    tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    let t2 = now_ms();

    // (Some(before_t1), None) -> None
    let before = pool
        .document_get_as_of_with_request_auth(
            "bi_docs",
            "d1",
            Some(before_t1),
            None,
            Some(&actor_a),
        )
        .await
        .expect("get before_t1");
    assert!(before.is_none(), "expected None before t1");

    // (Some(t1), None) -> v1
    let at_t1 = pool
        .document_get_as_of_with_request_auth("bi_docs", "d1", Some(t1), None, Some(&actor_a))
        .await
        .expect("get at t1")
        .expect("expected v1 at t1");
    assert_eq!(at_t1.get("val"), Some(&Value::String("v1".into())));

    // (Some(t2), None) -> v2
    let at_t2 = pool
        .document_get_as_of_with_request_auth("bi_docs", "d1", Some(t2), None, Some(&actor_a))
        .await
        .expect("get at t2")
        .expect("expected v2 at t2");
    assert_eq!(at_t2.get("val"), Some(&Value::String("v2".into())));

    // (None, Some(vt)) -> valid-time-only read returns current matching version
    let vt_only = pool
        .document_get_as_of_with_request_auth(
            "bi_docs",
            "d1",
            None,
            Some(vt_start + 1_000),
            Some(&actor_a),
        )
        .await
        .expect("get vt only")
        .expect("expected doc at vt");
    assert_eq!(vt_only.get("val"), Some(&Value::String("v2".into())));

    // (Some(t1), Some(vt)) -> bitemporal read
    let bitemp = pool
        .document_get_as_of_with_request_auth(
            "bi_docs",
            "d1",
            Some(t1),
            Some(vt_start + 1_000),
            Some(&actor_a),
        )
        .await
        .expect("get bitemporal")
        .expect("expected v1 at (t1, vt)");
    assert_eq!(bitemp.get("val"), Some(&Value::String("v1".into())));

    // (None, None) -> current row via NodeDb trait method
    let current = admin
        .document_get_as_of("bi_docs", "d1", None, None)
        .await
        .expect("get current");
    assert!(current.is_some());

    // Cross-actor pooled FID_REQUEST_AUTH: Actor B gets None on Actor A's historical v1
    let bob_view = pool
        .document_get_as_of_with_request_auth("bi_docs", "d1", Some(t1), None, Some(&actor_b))
        .await
        .expect("bob get at t1");
    assert!(
        bob_view.is_none(),
        "RLS must hide alice's historical v1 from bob"
    );

    // Non-bitemporal collection with as_of_ms or valid_time_ms returns typed error
    let err_sys = admin
        .document_get_as_of("plain_docs", "d1", Some(t1), None)
        .await;
    assert!(
        err_sys.is_err(),
        "expected error on non-bitemporal as_of_ms"
    );

    let err_vt = admin
        .document_get_as_of("plain_docs", "d1", None, Some(vt_start))
        .await;
    assert!(
        err_vt.is_err(),
        "expected error on non-bitemporal valid_time_ms"
    );
}
