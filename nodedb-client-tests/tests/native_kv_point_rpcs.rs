// SPDX-License-Identifier: BUSL-1.1

//! End-to-end TCP integration test for Issue #641: binary KV point RPCs
//! (`OpCode::KvGet = 0xA2`, `KvPut = 0xA3`, `KvDel = 0xA4`) with TTL,
//! non-KV collection rejection, and pooled `FID_REQUEST_AUTH = 99` RLS.

use std::collections::HashMap;
use std::sync::Arc;

use nodedb::control::security::jwks::registry::JwksRegistry;
use nodedb_client::native::pool::PoolConfig;
use nodedb_client::{NativeClient, NodeDb, Value};
use nodedb_test_support::jwks_fixture::{JwksFixture, loopback_egress, now_secs};
use nodedb_test_support::native_harness::NativeTestServer;
use nodedb_types::protocol::AuthMethod;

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

fn kv_obj(owner: &str, data: &str) -> Value {
    let mut m = HashMap::new();
    m.insert("owner".to_string(), Value::String(owner.to_string()));
    m.insert("data".to_string(), Value::String(data.to_string()));
    Value::Object(m)
}

#[tokio::test]
async fn native_kv_point_rpcs_ttl_delete_rls_and_type_checks() {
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
        "CREATE COLLECTION kv_plain (k TEXT PRIMARY KEY) WITH (engine = 'kv')",
        "CREATE COLLECTION kv_rls (k TEXT PRIMARY KEY) WITH (engine = 'kv')",
        "CREATE COLLECTION doc_coll",
        "CREATE RLS POLICY kv_owner_rls ON kv_rls FOR ALL USING (owner = $auth.username)",
        "GRANT ALL ON DATABASE default TO pool_user",
        "GRANT ALL ON DATABASE default TO actor_a",
        "GRANT ALL ON DATABASE default TO actor_b",
    ] {
        admin
            .execute_sql(sql, &[])
            .await
            .unwrap_or_else(|e| panic!("setup SQL failed: {sql}: {e}"));
    }

    // 1. TTL put -> get hits (exact value, no phantom "key") -> expiry -> None
    let ttl_val = kv_obj("admin", "ephemeral");
    admin
        .kv_put("kv_plain", "ttl_key", ttl_val.clone(), Some(150))
        .await
        .expect("kv_put with ttl");
    assert_eq!(
        admin
            .kv_get("kv_plain", "ttl_key")
            .await
            .expect("kv_get hit"),
        Some(ttl_val)
    );
    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    assert_eq!(
        admin
            .kv_get("kv_plain", "ttl_key")
            .await
            .expect("kv_get after expiry"),
        None
    );

    // 1b. Exact value round-trip for Object, String, Integer, Bytes, and Null
    for (k, val) in [
        ("rt_obj", kv_obj("alice", "exact")),
        ("rt_str", Value::String("hello world".into())),
        ("rt_int", Value::Integer(-42)),
        ("rt_bytes", Value::Bytes(vec![0x00, 0xff, 0xfe, 0x80])),
        ("rt_null", Value::Null),
    ] {
        admin
            .kv_put("kv_plain", k, val.clone(), None)
            .await
            .unwrap_or_else(|e| panic!("kv_put {k} failed: {e}"));
        let got = admin
            .kv_get("kv_plain", k)
            .await
            .unwrap_or_else(|e| panic!("kv_get {k} failed: {e}"));
        assert_eq!(got, Some(val), "exact round-trip mismatch for {k}");
    }
    assert_eq!(
        admin
            .kv_get("kv_plain", "rt_missing")
            .await
            .expect("kv_get missing"),
        None
    );

    // 2. Delete existing key and clean no-op on missing key
    admin
        .kv_put("kv_plain", "del_key", kv_obj("admin", "gone"), None)
        .await
        .expect("kv_put del_key");
    admin
        .kv_del("kv_plain", "del_key")
        .await
        .expect("kv_del existing");
    assert!(
        admin
            .kv_get("kv_plain", "del_key")
            .await
            .expect("kv_get deleted")
            .is_none()
    );
    admin
        .kv_del("kv_plain", "missing_key")
        .await
        .expect("kv_del missing no-op");

    // 3. Pooled FID_REQUEST_AUTH with KV RLS
    let actor_a = mint_actor_jwt(&jwks, "actor_a", 300);
    let actor_b = mint_actor_jwt(&jwks, "actor_b", 300);
    let pool = password_client(addr, "pool_user", "pool_pass", 1);

    pool.kv_put_with_request_auth(
        "kv_rls",
        "k1",
        kv_obj("actor_a", "secret"),
        None,
        Some(&actor_a),
    )
    .await
    .expect("actor_a kv_put");

    assert!(
        pool.kv_get_with_request_auth("kv_rls", "k1", Some(&actor_a))
            .await
            .expect("alice kv_get")
            .is_some()
    );
    assert!(
        pool.kv_get_with_request_auth("kv_rls", "k1", Some(&actor_b))
            .await
            .expect("bob kv_get")
            .is_none(),
        "RLS must hide alice's KV entry from bob"
    );

    // Cross-actor put/del rejected
    assert!(
        pool.kv_put_with_request_auth(
            "kv_rls",
            "k1",
            kv_obj("actor_a", "hijack"),
            None,
            Some(&actor_b),
        )
        .await
        .is_err(),
        "bob must not overwrite alice's row"
    );
    // Opaque non-map value on RLS-protected KV fails closed
    assert!(
        pool.kv_put_with_request_auth(
            "kv_rls",
            "k_opaque",
            Value::String("not-a-map".into()),
            None,
            Some(&actor_a),
        )
        .await
        .is_err(),
        "non-map value must fail closed under KV write RLS"
    );

    pool.kv_del_with_request_auth("kv_rls", "k1", Some(&actor_a))
        .await
        .expect("alice kv_del");
    assert!(
        pool.kv_get_with_request_auth("kv_rls", "k1", Some(&actor_a))
            .await
            .expect("alice kv_get after del")
            .is_none()
    );

    // 4. Calling KV point RPCs on a Document collection returns typed error
    assert!(admin.kv_get("doc_coll", "k1").await.is_err());
    assert!(
        admin
            .kv_put("doc_coll", "k1", kv_obj("admin", "x"), None)
            .await
            .is_err()
    );
    assert!(admin.kv_del("doc_coll", "k1").await.is_err());
}
