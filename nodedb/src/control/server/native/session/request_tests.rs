// SPDX-License-Identifier: BUSL-1.1

//! Unit tests for `NativeSession` per-frame `FID_REQUEST_AUTH = 99` handling
//! and transaction-owner isolation.

use std::sync::Arc;

use super::super::request_auth::resolve_frame_request_auth;
use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::config::auth::{JwtAuthConfig, JwtProviderConfig};
use crate::control::security::egress::EgressPolicy;
use crate::control::security::identity::{AuthenticatedIdentity, DatabaseSet, Role};
use crate::control::security::jwks::key::{KeyType, VerificationKey};
use crate::control::security::jwks::registry::JwksRegistry;
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::server::admission::AdmissionRegistry;
use crate::control::server::native::session::NativeConnectionResources;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};
use crate::wal::WalManager;
use nodedb_types::protocol::NativeRequest;

fn base64_url_encode(data: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = chunk.get(1).copied().unwrap_or(0) as u32;
        let b2 = chunk.get(2).copied().unwrap_or(0) as u32;
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((n >> 6) & 63) as usize] as char);
        }
        if chunk.len() > 2 {
            out.push(TABLE[(n & 63) as usize] as char);
        }
    }
    out
}

fn sign_es256(signing_key: &p256::ecdsa::SigningKey, payload: &serde_json::Value) -> String {
    use p256::ecdsa::{Signature, signature::Signer};
    let header = base64_url_encode(br#"{"alg":"ES256","typ":"JWT","kid":"k1"}"#);
    let payload_json = serde_json::to_string(payload).expect("serialize payload");
    let payload_b64 = base64_url_encode(payload_json.as_bytes());
    let signing_input = format!("{header}.{payload_b64}");
    let sig: Signature = signing_key.sign(signing_input.as_bytes());
    format!("{signing_input}.{}", base64_url_encode(&sig.to_bytes()))
}

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after epoch")
        .as_secs()
}

async fn test_state_with_es256(
    max_token_lifetime_secs: u64,
) -> (Arc<SharedState>, p256::ecdsa::SigningKey, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("test.wal")).expect("wal"));
    let (dispatcher, _dp) = Dispatcher::new(1, 64);
    let mut state = SharedState::new(dispatcher, wal).expect("shared state");

    let signing_key = p256::ecdsa::SigningKey::from_slice(&[7u8; 32]).expect("p256 key");
    let point = signing_key.verifying_key().to_sec1_point(false);

    let policy = Arc::new(
        EgressPolicy::from_parts(true, &["auth.example.com".into()], &["127.0.0.0/8".into()])
            .expect("policy"),
    );
    let mut claims_remap = std::collections::HashMap::new();
    claims_remap.insert("emp_tenant_id".into(), "tenant_key".into());
    let cfg = JwtAuthConfig {
        allowed_algorithms: vec!["ES256".into()],
        clock_skew_secs: 5,
        max_token_lifetime_secs,
        claims: claims_remap,
        providers: vec![JwtProviderConfig {
            name: "emp-minter".into(),
            jwks_url: "https://auth.example.com/.well-known/jwks.json".into(),
            issuer: "https://minter.my.emp.internal".into(),
            audience: "nodedb".into(),
            tenant_id: 1,
            revocation_url: None,
            revocation_poll_secs: 30,
            revocation_fail_closed: false,
        }],
        ..JwtAuthConfig::default()
    };
    let registry = JwksRegistry::init(cfg, policy).await.expect("jwks init");
    registry.insert_static_test_key(
        "emp-minter",
        VerificationKey {
            kid: "k1".into(),
            algorithm: "ES256".into(),
            key_type: KeyType::EcP256(point.as_bytes().to_vec()),
        },
    );
    Arc::get_mut(&mut state).expect("sole owner").jwks_registry = Some(Arc::new(registry));
    (state, signing_key, dir)
}

fn pool_anon_identity() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        100,
        "emp_pool_anon",
        TenantId::new(1),
        crate::control::security::identity::AuthMethod::CleartextPassword,
        vec![Role::ReadOnly],
        Some(DatabaseId::DEFAULT),
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    )
}

async fn make_test_session(
    state: Arc<SharedState>,
    identity: AuthenticatedIdentity,
) -> (NativeSession, std::net::SocketAddr) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (accept_res, connect_res) =
        tokio::join!(listener.accept(), tokio::net::TcpStream::connect(addr));
    let (_server_accepted, _) = accept_res.expect("accept");
    let client_stream = connect_res.expect("connect");

    let admission = Arc::new(AdmissionRegistry::default());
    let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
    let permit = semaphore.acquire_owned().await.expect("global permit");
    let resources = NativeConnectionResources::new(addr, Arc::clone(&state));
    let mut session = NativeSession::new(
        client_stream,
        addr,
        state,
        AuthMode::Password,
        admission,
        permit,
        resources,
    );
    session.auth_context = Some(
        crate::control::security::auth_context::AuthContext::from_identity(
            &identity,
            "s_pool_base".into(),
        ),
    );
    session.identity = Some(identity);
    (session, addr)
}

#[tokio::test]
async fn request_auth_rejects_oversized_empty_lifetime_and_array_bounds() {
    let (state, signing_key, _dir) = test_state_with_es256(60).await;
    let pool_id = pool_anon_identity();

    // > 4096 bytes rejected.
    let oversized = "a".repeat(4097);
    let err = resolve_frame_request_auth(&state, &pool_id, DatabaseId::DEFAULT, 1, &oversized)
        .await
        .expect_err(">4096 bytes must fail");
    assert_eq!(err.status, ResponseStatus::Error);

    // Empty rejected.
    let err = resolve_frame_request_auth(&state, &pool_id, DatabaseId::DEFAULT, 2, "")
        .await
        .expect_err("empty must fail");
    assert_eq!(err.status, ResponseStatus::Error);

    // exp - iat > max_token_lifetime_secs (60) rejected.
    let now = now_secs();
    let long_lived = sign_es256(
        &signing_key,
        &serde_json::json!({
            "iss": "https://minter.my.emp.internal",
            "aud": "nodedb",
            "sub": "01JUSER",
            "iat": now,
            "exp": now + 120,
            "roles": ["readwrite"],
        }),
    );
    let err = resolve_frame_request_auth(&state, &pool_id, DatabaseId::DEFAULT, 3, &long_lived)
        .await
        .expect_err("lifetime > max_token_lifetime_secs must fail");
    assert_eq!(err.status, ResponseStatus::Error);

    // Array claim > 16 items rejected (roles).
    let many_roles: Vec<String> = (0..17).map(|i| format!("r{i}")).collect();
    let too_many_roles = sign_es256(
        &signing_key,
        &serde_json::json!({
            "iss": "https://minter.my.emp.internal",
            "aud": "nodedb",
            "sub": "01JUSER",
            "iat": now,
            "exp": now + 60,
            "roles": many_roles,
        }),
    );
    let err = resolve_frame_request_auth(&state, &pool_id, DatabaseId::DEFAULT, 4, &too_many_roles)
        .await
        .expect_err(">16 role items must fail");
    assert_eq!(err.status, ResponseStatus::Error);

    // Nested array claim > 16 items rejected (org_ids).
    let many_orgs: Vec<String> = (0..17).map(|i| format!("org_{i}")).collect();
    let too_many_orgs = sign_es256(
        &signing_key,
        &serde_json::json!({
            "iss": "https://minter.my.emp.internal",
            "aud": "nodedb",
            "sub": "01JUSER",
            "iat": now,
            "exp": now + 60,
            "roles": ["readwrite"],
            "org_ids": many_orgs,
        }),
    );
    let err = resolve_frame_request_auth(&state, &pool_id, DatabaseId::DEFAULT, 5, &too_many_orgs)
        .await
        .expect_err(">16 org_ids items must fail");
    assert_eq!(err.status, ResponseStatus::Error);

    // Whitespace-separated `scope` string > 16 tokens rejected.
    let many_scopes = (0..17)
        .map(|i| format!("s:{i}"))
        .collect::<Vec<_>>()
        .join(" ");
    let too_many_scopes = sign_es256(
        &signing_key,
        &serde_json::json!({
            "iss": "https://minter.my.emp.internal",
            "aud": "nodedb",
            "sub": "01JUSER",
            "iat": now,
            "exp": now + 60,
            "roles": ["readwrite"],
            "scope": many_scopes,
        }),
    );
    let err =
        resolve_frame_request_auth(&state, &pool_id, DatabaseId::DEFAULT, 6, &too_many_scopes)
            .await
            .expect_err(">16 scope tokens must fail");
    assert_eq!(err.status, ResponseStatus::Error);
}

#[tokio::test]
async fn request_auth_overrides_ephemeral_identity_without_mutating_session() {
    let (state, signing_key, _dir) = test_state_with_es256(60).await;
    state
        .roles
        .create_role("tenant_reader", TenantId::new(1), None, None)
        .expect("define custom role tenant_reader");
    let pool_id = pool_anon_identity();
    let now = now_secs();
    let token = sign_es256(
        &signing_key,
        &serde_json::json!({
            "iss": "https://minter.my.emp.internal",
            "aud": "nodedb",
            "sub": "01JUSER_ALICE",
            "sid": "01JSESSION_ALICE",
            "iat": now,
            "exp": now + 60,
            "emp_tenant_id": "01JTENANT_ALPHA",
            "org_id": "01JORG_MAIN",
            "roles": ["readwrite", "tenant_reader"],
            "scopes": ["payroll:approve"],
        }),
    );

    let (eph_id, eph_verified, eph_sid) =
        resolve_frame_request_auth(&state, &pool_id, DatabaseId::DEFAULT, 1, &token)
            .await
            .expect("valid request_auth must succeed");

    assert_eq!(eph_id.username, "01JUSER_ALICE");
    assert_eq!(
        eph_id.roles,
        vec![Role::ReadWrite, Role::Custom("tenant_reader".into())]
    );
    assert_eq!(eph_sid, "01JSESSION_ALICE");

    let scope = RequestAuthScope::builder(&eph_id, state.auth_stores())
        .with_session_database(Some(DatabaseId::DEFAULT))
        .with_session_id(eph_sid)
        .with_verified_jwt(&eph_verified)
        .build()
        .expect("build scope");
    let auth = scope.auth();
    assert_eq!(auth.id, "01JUSER_ALICE");
    assert_eq!(auth.tenant_key.as_deref(), Some("01JTENANT_ALPHA"));
    assert_eq!(auth.org_id.as_deref(), Some("01JORG_MAIN"));
    assert_eq!(auth.roles, vec!["readwrite", "tenant_reader"]);
    assert_eq!(auth.permissions, vec!["payroll:approve"]);

    let (mut session, _addr) = make_test_session(Arc::clone(&state), pool_id).await;
    assert!(session.verified_jwt.is_none());

    // Dispatch a SHOW frame carrying `request_auth`.
    let req = NativeRequest {
        seq: 10,
        op: OpCode::Show,
        fields: RequestFields::Text(TextFields {
            key: Some("server_version".into()),
            request_auth: Some(token),
            ..Default::default()
        }),
    };
    let outcome = session.handle_request(req).await;
    assert_eq!(outcome.into_response().status, ResponseStatus::Ok);

    // Session identity, auth_context, and verified_jwt are untouched.
    assert_eq!(
        session.identity.as_ref().map(|i| i.username.as_str()),
        Some("emp_pool_anon")
    );
    assert!(session.verified_jwt.is_none());
    assert_eq!(
        session
            .auth_context
            .as_ref()
            .and_then(|c| c.tenant_key.as_deref()),
        None
    );

    // Subsequent frame without `request_auth` still runs as `emp_pool_anon`.
    let req2 = NativeRequest {
        seq: 11,
        op: OpCode::Show,
        fields: RequestFields::Text(TextFields {
            key: Some("server_version".into()),
            request_auth: None,
            ..Default::default()
        }),
    };
    let outcome2 = session.handle_request(req2).await;
    assert_eq!(outcome2.into_response().status, ResponseStatus::Ok);
    assert_eq!(
        session.identity.as_ref().map(|i| i.username.as_str()),
        Some("emp_pool_anon")
    );
}

#[tokio::test]
async fn request_auth_enforces_stateful_jwt_policy_tenant_and_database_scope() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("test.wal")).expect("wal"));
    let (dispatcher, _dp) = Dispatcher::new(1, 64);
    let mut state = SharedState::new(dispatcher, wal).expect("shared state");

    let signing_key = p256::ecdsa::SigningKey::from_slice(&[9u8; 32]).expect("p256 key");
    let point = signing_key.verifying_key().to_sec1_point(false);

    let policy = Arc::new(
        EgressPolicy::from_parts(true, &["auth.example.com".into()], &["127.0.0.0/8".into()])
            .expect("policy"),
    );
    let cfg = JwtAuthConfig {
        allowed_algorithms: vec!["ES256".into()],
        clock_skew_secs: 5,
        max_token_lifetime_secs: 60,
        enforce_scopes: true,
        jit_provisioning: true,
        status_claim: None,
        providers: vec![
            JwtProviderConfig {
                name: "minter-t1".into(),
                jwks_url: "https://auth.example.com/.well-known/jwks.json".into(),
                issuer: "https://minter-t1.emp.internal".into(),
                audience: "nodedb".into(),
                tenant_id: 1,
                revocation_url: None,
                revocation_poll_secs: 30,
                revocation_fail_closed: false,
            },
            JwtProviderConfig {
                name: "minter-t2".into(),
                jwks_url: "https://auth.example.com/.well-known/jwks.json".into(),
                issuer: "https://minter-t2.emp.internal".into(),
                audience: "nodedb".into(),
                tenant_id: 2,
                revocation_url: None,
                revocation_poll_secs: 30,
                revocation_fail_closed: false,
            },
        ],
        ..JwtAuthConfig::default()
    };
    let registry = JwksRegistry::init(cfg, policy).await.expect("jwks init");
    let vkey = VerificationKey {
        kid: "k1".into(),
        algorithm: "ES256".into(),
        key_type: KeyType::EcP256(point.as_bytes().to_vec()),
    };
    registry.insert_static_test_key("minter-t1", vkey.clone());
    registry.insert_static_test_key("minter-t2", vkey);
    Arc::get_mut(&mut state).expect("sole owner").jwks_registry = Some(Arc::new(registry));

    let pool_t1 = AuthenticatedIdentity::new_regular(
        100,
        "emp_pool_anon",
        TenantId::new(1),
        crate::control::security::identity::AuthMethod::CleartextPassword,
        vec![Role::ReadOnly],
        Some(DatabaseId::DEFAULT),
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT, DatabaseId::new(2)]),
    );
    let now = now_secs();

    // 1. Undefined custom role rejected.
    let undefined_role = sign_es256(
        &signing_key,
        &serde_json::json!({
            "iss": "https://minter-t1.emp.internal",
            "aud": "nodedb",
            "sub": "u1",
            "iat": now,
            "exp": now + 60,
            "roles": ["ghost_role"],
        }),
    );
    let err = resolve_frame_request_auth(&state, &pool_t1, DatabaseId::DEFAULT, 1, &undefined_role)
        .await
        .expect_err("undefined custom role must be refused");
    assert_eq!(err.status, ResponseStatus::Error);

    // 2. Undefined scope rejected when enforce_scopes = true.
    let undefined_scope = sign_es256(
        &signing_key,
        &serde_json::json!({
            "iss": "https://minter-t1.emp.internal",
            "aud": "nodedb",
            "sub": "u1",
            "iat": now,
            "exp": now + 60,
            "roles": ["readwrite"],
            "permissions": ["undeclared:scope"],
        }),
    );
    let err =
        resolve_frame_request_auth(&state, &pool_t1, DatabaseId::DEFAULT, 2, &undefined_scope)
            .await
            .expect_err("undeclared scope must be refused when enforce_scopes = true");
    assert_eq!(err.status, ResponseStatus::Error);

    // 3. Suspended account status rejected.
    let suspended_user = sign_es256(
        &signing_key,
        &serde_json::json!({
            "iss": "https://minter-t1.emp.internal",
            "aud": "nodedb",
            "sub": "u_suspended",
            "iat": now,
            "exp": now + 60,
            "roles": ["readwrite"],
            "status": "suspended",
        }),
    );
    let err = resolve_frame_request_auth(&state, &pool_t1, DatabaseId::DEFAULT, 3, &suspended_user)
        .await
        .expect_err("suspended user must be refused");
    assert_eq!(err.status, ResponseStatus::Error);

    // 4. Cross-tenant token rejected outright.
    let cross_tenant = sign_es256(
        &signing_key,
        &serde_json::json!({
            "iss": "https://minter-t2.emp.internal",
            "aud": "nodedb",
            "sub": "u_other_tenant",
            "iat": now,
            "exp": now + 60,
            "roles": ["readwrite"],
        }),
    );
    let err = resolve_frame_request_auth(&state, &pool_t1, DatabaseId::DEFAULT, 4, &cross_tenant)
        .await
        .expect_err("cross-tenant assertion must be refused");
    assert_eq!(err.status, ResponseStatus::Error);
    assert!(
        err.error
            .as_ref()
            .is_some_and(|e| e.message.contains("tenant"))
    );

    // 5. Explicit database restriction excluding current_database is rejected.
    let restricted_db = sign_es256(
        &signing_key,
        &serde_json::json!({
            "iss": "https://minter-t1.emp.internal",
            "aud": "nodedb",
            "sub": "u_db3_only",
            "iat": now,
            "exp": now + 60,
            "roles": ["readwrite"],
            "databases": [3],
        }),
    );
    let err = resolve_frame_request_auth(&state, &pool_t1, DatabaseId::new(2), 5, &restricted_db)
        .await
        .expect_err("explicit database restriction excluding current_database must fail");
    assert_eq!(err.status, ResponseStatus::Error);
    assert_eq!(err.error.as_ref().map(|e| e.code.as_str()), Some("42501"));

    // 6. Wildcard/default-db assertion receives current_database when session permits it.
    let wildcard_db = sign_es256(
        &signing_key,
        &serde_json::json!({
            "iss": "https://minter-t1.emp.internal",
            "aud": "nodedb",
            "sub": "u_wildcard",
            "iat": now,
            "exp": now + 60,
            "roles": ["readwrite"],
        }),
    );
    let (eph_id, _, _) =
        resolve_frame_request_auth(&state, &pool_t1, DatabaseId::new(2), 6, &wildcard_db)
            .await
            .expect("wildcard assertion allowed for session-permitted db 2");
    assert!(eph_id.can_access_database(DatabaseId::new(2)));

    // 7. Failed request_auth inside an active transaction marks the transaction failed.
    let (mut session, addr) = make_test_session(Arc::clone(&state), pool_t1).await;
    session.sessions.ensure_session(addr);
    session.sessions.begin(addr).expect("begin txn");
    assert_eq!(
        session.sessions.transaction_state(addr),
        TransactionState::InBlock
    );

    let bad_req = NativeRequest {
        seq: 20,
        op: OpCode::Show,
        fields: RequestFields::Text(TextFields {
            key: Some("server_version".into()),
            request_auth: Some(cross_tenant),
            ..Default::default()
        }),
    };
    let outcome = session.handle_request(bad_req).await;
    assert_eq!(outcome.into_response().status, ResponseStatus::Error);
    assert_eq!(
        session.sessions.transaction_state(addr),
        TransactionState::Failed
    );
}

#[tokio::test]
async fn active_transaction_forbids_mid_tx_identity_switch_and_unauthenticated_commit() {
    let (state, signing_key, _dir) = test_state_with_es256(60).await;
    let pool_id = pool_anon_identity();
    let now = now_secs();
    let token_alice = sign_es256(
        &signing_key,
        &serde_json::json!({
            "iss": "https://minter.my.emp.internal",
            "aud": "nodedb",
            "sub": "01JUSER_ALICE",
            "iat": now,
            "exp": now + 60,
            "roles": ["readwrite"],
        }),
    );
    let token_bob = sign_es256(
        &signing_key,
        &serde_json::json!({
            "iss": "https://minter.my.emp.internal",
            "aud": "nodedb",
            "sub": "01JUSER_BOB",
            "iat": now,
            "exp": now + 60,
            "roles": ["readwrite"],
        }),
    );

    let (mut session, addr) = make_test_session(Arc::clone(&state), pool_id).await;

    // 1. BEGIN as Alice succeeds and binds active_txn_owner to Alice.
    let begin_req = NativeRequest {
        seq: 1,
        op: OpCode::Begin,
        fields: RequestFields::Text(TextFields {
            request_auth: Some(token_alice.clone()),
            ..Default::default()
        }),
    };
    assert_eq!(
        session
            .handle_request(begin_req)
            .await
            .into_response()
            .status,
        ResponseStatus::Ok
    );
    assert_eq!(
        session.sessions.transaction_state(addr),
        TransactionState::InBlock
    );

    // 2. Switching to Bob mid-transaction fails with 28000 and aborts the block.
    let bob_req = NativeRequest {
        seq: 2,
        op: OpCode::Show,
        fields: RequestFields::Text(TextFields {
            key: Some("server_version".into()),
            request_auth: Some(token_bob),
            ..Default::default()
        }),
    };
    let bob_resp = session.handle_request(bob_req).await.into_response();
    assert_eq!(bob_resp.status, ResponseStatus::Error);
    assert_eq!(
        bob_resp.error.as_ref().map(|e| e.code.as_str()),
        Some("28000")
    );
    assert_eq!(
        session.sessions.transaction_state(addr),
        TransactionState::Failed
    );

    // Rollback clears the failed block and active_txn_owner.
    let rb_req = NativeRequest {
        seq: 3,
        op: OpCode::Rollback,
        fields: RequestFields::Text(TextFields::default()),
    };
    assert_eq!(
        session.handle_request(rb_req).await.into_response().status,
        ResponseStatus::Ok
    );
    assert_eq!(
        session.sessions.transaction_state(addr),
        TransactionState::Idle
    );
    assert!(session.active_txn_owner.is_none());

    // 3. BEGIN as Alice, then COMMIT without request_auth (pool base identity) is rejected.
    let begin2 = NativeRequest {
        seq: 4,
        op: OpCode::Begin,
        fields: RequestFields::Text(TextFields {
            request_auth: Some(token_alice.clone()),
            ..Default::default()
        }),
    };
    assert_eq!(
        session.handle_request(begin2).await.into_response().status,
        ResponseStatus::Ok
    );
    let unauth_commit = NativeRequest {
        seq: 5,
        op: OpCode::Commit,
        fields: RequestFields::Text(TextFields::default()),
    };
    let unauth_resp = session.handle_request(unauth_commit).await.into_response();
    assert_eq!(unauth_resp.status, ResponseStatus::Error);
    assert_eq!(
        unauth_resp.error.as_ref().map(|e| e.code.as_str()),
        Some("28000")
    );
    assert_eq!(
        session.sessions.transaction_state(addr),
        TransactionState::Failed
    );

    // Rollback to return to Idle.
    let rb2 = NativeRequest {
        seq: 6,
        op: OpCode::Rollback,
        fields: RequestFields::Text(TextFields {
            request_auth: Some(token_alice.clone()),
            ..Default::default()
        }),
    };
    assert_eq!(
        session.handle_request(rb2).await.into_response().status,
        ResponseStatus::Ok
    );

    // 4. BEGIN + SHOW + COMMIT all as Alice succeeds and clears active_txn_owner.
    let begin3 = NativeRequest {
        seq: 7,
        op: OpCode::Begin,
        fields: RequestFields::Text(TextFields {
            request_auth: Some(token_alice.clone()),
            ..Default::default()
        }),
    };
    assert_eq!(
        session.handle_request(begin3).await.into_response().status,
        ResponseStatus::Ok
    );
    let show3 = NativeRequest {
        seq: 8,
        op: OpCode::Show,
        fields: RequestFields::Text(TextFields {
            key: Some("server_version".into()),
            request_auth: Some(token_alice.clone()),
            ..Default::default()
        }),
    };
    assert_eq!(
        session.handle_request(show3).await.into_response().status,
        ResponseStatus::Ok
    );
    let commit3 = NativeRequest {
        seq: 9,
        op: OpCode::Commit,
        fields: RequestFields::Text(TextFields {
            request_auth: Some(token_alice),
            ..Default::default()
        }),
    };
    assert_eq!(
        session.handle_request(commit3).await.into_response().status,
        ResponseStatus::Ok
    );
    assert_eq!(
        session.sessions.transaction_state(addr),
        TransactionState::Idle
    );
    assert!(session.active_txn_owner.is_none());
}

#[tokio::test]
async fn request_auth_rejects_expired_and_cross_tenant_on_text_graph_and_delete_opcodes() {
    let (state, signing_key, _dir) = test_state_with_es256(3600).await;
    let addr: std::net::SocketAddr = "127.0.0.1:41009".parse().unwrap();
    let pool_identity = AuthenticatedIdentity {
        subject: "pool-svc".into(),
        tenant_id: TenantId::from_raw(1),
        roles: vec![Role::User],
        allowed_databases: DatabaseSet::All,
        ..Default::default()
    };
    let mut session = make_authenticated_session(Arc::clone(&state), addr, pool_identity);
    let now = now_secs();

    let expired_jwt = sign_es256(
        &signing_key,
        &serde_json::json!({
            "iss": "https://auth.example.com",
            "aud": "nodedb",
            "sub": "alice",
            "emp_tenant_id": "t1",
            "iat": now - 7200,
            "exp": now - 60,
        }),
    );

    let cross_tenant_jwt = sign_es256(
        &signing_key,
        &serde_json::json!({
            "iss": "https://auth.example.com",
            "aud": "nodedb",
            "sub": "mallory",
            "emp_tenant_id": "t2",
            "iat": now,
            "exp": now + 300,
        }),
    );

    let ops: Vec<(u64, OpCode, TextFields)> = vec![
        (
            1,
            OpCode::TextSearch,
            TextFields {
                collection: Some("docs".into()),
                query_text: Some("hello".into()),
                allowed_ids: Some(vec!["d1".into()]),
                ..Default::default()
            },
        ),
        (
            2,
            OpCode::GraphHop,
            TextFields {
                collection: Some("g".into()),
                from_node: Some("n1".into()),
                ..Default::default()
            },
        ),
        (
            3,
            OpCode::EdgePut,
            TextFields {
                collection: Some("g".into()),
                from_node: Some("n1".into()),
                to_node: Some("n2".into()),
                edge_type: Some("KNOWS".into()),
                ..Default::default()
            },
        ),
        (
            4,
            OpCode::EdgeDelete,
            TextFields {
                collection: Some("g".into()),
                from_node: Some("n1".into()),
                to_node: Some("n2".into()),
                edge_type: Some("KNOWS".into()),
                ..Default::default()
            },
        ),
        (
            5,
            OpCode::PointDelete,
            TextFields {
                collection: Some("docs".into()),
                document_id: Some("d1".into()),
                ..Default::default()
            },
        ),
    ];

    for (seq, op, base_fields) in ops {
        let mut expired_fields = base_fields.clone();
        expired_fields.request_auth = Some(expired_jwt.clone());
        let resp = session
            .handle_request(NativeRequest {
                seq,
                op,
                fields: RequestFields::Text(expired_fields),
            })
            .await
            .into_response();
        assert_eq!(resp.status, ResponseStatus::Error, "{op:?} expired");
        assert_eq!(resp.error_code.as_deref(), Some("28000"), "{op:?} expired");

        let mut xt_fields = base_fields;
        xt_fields.request_auth = Some(cross_tenant_jwt.clone());
        let resp = session
            .handle_request(NativeRequest {
                seq: seq + 100,
                op,
                fields: RequestFields::Text(xt_fields),
            })
            .await
            .into_response();
        assert_eq!(resp.status, ResponseStatus::Error, "{op:?} cross-tenant");
        assert_eq!(
            resp.error_code.as_deref(),
            Some("28000"),
            "{op:?} cross-tenant"
        );
    }

    assert_eq!(session.identity.as_ref().unwrap().subject, "pool-svc");
}
