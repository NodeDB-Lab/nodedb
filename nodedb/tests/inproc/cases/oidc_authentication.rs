// SPDX-License-Identifier: BUSL-1.1

//! Integration tests for catalog-backed OIDC authentication.

use std::sync::Arc;

use base64::Engine;
use nodedb::config::auth::{JwtAuthConfig, JwtProviderConfig};
use nodedb::control::security::catalog::{StoredClaimMappingRule, StoredOidcProvider};
use nodedb::control::security::jwks::registry::JwksRegistry;
use nodedb::control::security::oidc::{claim_mapping::apply_claim_mapping, verify_bearer_token};
use nodedb::control::server::session_auth::authenticate_bearer_jwt;
use nodedb_test_support::jwks_fixture::{loopback_egress, loopback_sources};
use nodedb_test_support::pgwire_auth_helpers::{
    ddl_err, ddl_ok, make_state_with_catalog_configured, superuser,
};

/// The peer address every bearer attempt in the OIDC tests comes from.
pub(super) const PEER: &str = "203.0.113.10:5000";

/// The session id every accepted bearer login in the OIDC tests carries.
pub(super) const SESSION: &str = "s_oidc_test";

// ── Catalog-backed bearer verification ─────────────────────────────────────

/// The `[auth.jwt]` section every catalog-provider test runs under. Its
/// registry fetches from the loopback fixture server through
/// [`loopback_egress`].
pub(super) fn loopback_jwks_config() -> JwtAuthConfig {
    JwtAuthConfig::default()
}

/// A catalog-backed state whose JWKS registry is built from `config`. The
/// registry is set before the gateway install, as production boot sets it.
pub(super) async fn state_with_registry(
    config: JwtAuthConfig,
) -> nodedb_test_support::pgwire_auth_helpers::BootedState {
    let registry = JwksRegistry::init(config, loopback_egress())
        .await
        .expect("test JWKS registry must initialize");
    make_state_with_catalog_configured(|state| {
        state.remote_sources = loopback_sources();
        state.jwks_registry = Some(Arc::new(registry));
    })
}

pub(super) async fn spawn_static_jwks(body: String) -> String {
    let listener = tokio::net::TcpListener::bind("[::]:0")
        .await
        .expect("JWKS fixture must bind");
    let addr = listener
        .local_addr()
        .expect("JWKS fixture must expose its address");
    tokio::spawn(async move {
        loop {
            if let Ok((mut stream, _)) = listener.accept().await {
                use tokio::io::AsyncWriteExt;

                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(response.as_bytes()).await;
            }
        }
    });
    format!("http://localhost:{}/jwks.json", addr.port())
}

#[derive(zerompk::ToMessagePack)]
#[msgpack(map)]
struct ProviderWithoutTenant {
    provider_name: String,
    issuer: String,
    jwks_uri: String,
    audience: Option<String>,
    claim_mapping: Vec<nodedb::control::security::catalog::oidc_providers::StoredClaimMappingRule>,
    created_at_lsn: u64,
}

pub(super) fn forged_signature(token: &str) -> String {
    let (signing_input, signature) = token
        .rsplit_once('.')
        .expect("signed JWT fixture must have a signature");
    format!("{signing_input}.{}", "A".repeat(signature.len()))
}

fn assert_generic_oidc_authentication_failure(error: impl std::fmt::Display) -> String {
    let error = error.to_string();
    assert!(
        error.contains("OIDC authentication failed"),
        "expected the generic OIDC authentication failure, got: {error}"
    );
    let lowercased = error.to_lowercase();
    for detail in [
        "issuer",
        "audience",
        "provider",
        "signature",
        "tenant",
        "binding",
        "unavailable",
    ] {
        assert!(
            !lowercased.contains(detail),
            "unauthenticated token error must not disclose {detail}: {error}"
        );
    }
    error
}

pub(super) fn signed_jwt_fixture(issuer: &str, audience: &str, tenant_id: u64) -> (String, String) {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("fixture clock must be after epoch")
        .as_secs();
    signed_jwt_fixture_with_expiry(issuer, audience, tenant_id, now + 3_600)
}

pub(super) fn signed_jwt_fixture_with_expiry(
    issuer: &str,
    audience: &str,
    tenant_id: u64,
    exp: u64,
) -> (String, String) {
    use rsa::pkcs1v15::SigningKey;
    use rsa::signature::{SignatureEncoding, Signer};
    use rsa::traits::PublicKeyParts;

    let mut rng = getrandom::SysRng;
    let private_key =
        rsa::PrivateKey::new(&mut rng, 1024).expect("RSA fixture key generation must succeed");
    let public_key = rsa::PublicKey::from(&private_key);
    let encode = |bytes: &[u8]| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
    let jwks = format!(
        r#"{{"keys":[{{"kty":"RSA","kid":"catalog-tenant-binding","alg":"RS256","use":"sig","n":"{}","e":"{}"}}]}}"#,
        encode(&public_key.n().as_ref().to_be_bytes_trimmed_vartime()),
        encode(&public_key.e().to_be_bytes_trimmed_vartime()),
    );
    let header = encode(br#"{"alg":"RS256","kid":"catalog-tenant-binding"}"#);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("fixture clock must be after epoch")
        .as_secs();
    let issued_at = if exp > now {
        now
    } else {
        exp.saturating_sub(1).max(1)
    };
    let payload = encode(
        format!(
            r#"{{"iss":"{issuer}","aud":"{audience}","sub":"alice","tenant_id":{tenant_id},"iat":{issued_at},"exp":{exp},"user_id":42}}"#
        )
        .as_bytes(),
    );
    let signing_input = format!("{header}.{payload}");
    let signing_key = SigningKey::<sha2_011::Sha256>::new(private_key);
    let signature: rsa::pkcs1v15::Signature = signing_key.sign(signing_input.as_bytes());

    (
        jwks,
        format!("{signing_input}.{}", encode(&signature.to_bytes())),
    )
}

#[tokio::test]
async fn catalog_provider_tenant_binding_overrides_signed_tenant_claim() {
    let issuer = "https://catalog-idp.example/";
    let (jwks, token) = signed_jwt_fixture(issuer, "nodedb-api", 999);
    let jwks_uri = spawn_static_jwks(jwks).await;
    let state = state_with_registry(loopback_jwks_config()).await;
    let su = superuser();

    ddl_ok(&state, &su, "CREATE TENANT acme ID 42").await;
    ddl_ok(
        &state,
        &su,
        &format!(
            "CREATE OIDC PROVIDER catalog_idp \
             ISSUER '{issuer}' \
             JWKS_URI '{jwks_uri}' \
             AUDIENCE 'nodedb-api' \
             TENANT 42 \
             CLAIM MAPPING WHEN sub = '*' SET DEFAULT_DATABASE = 0"
        ),
    )
    .await;

    let (identity, _claims) = verify_bearer_token(&state, &token, PEER, SESSION)
        .await
        .expect("catalog-backed OIDC token must validate");
    assert_eq!(
        identity.tenant_id.as_u64(),
        42,
        "the catalog provider TENANT binding, not the signed tenant_id claim, determines the identity tenant"
    );
}

#[tokio::test]
async fn catalog_provider_does_not_reuse_static_provider_cache_entry() {
    let catalog_issuer = "https://catalog-collision-idp.example/";
    let (static_jwks, token) = signed_jwt_fixture(catalog_issuer, "catalog-api", 999);
    let (catalog_jwks, _) = signed_jwt_fixture(catalog_issuer, "catalog-api", 999);
    let static_jwks_uri = spawn_static_jwks(static_jwks).await;
    let catalog_jwks_uri = spawn_static_jwks(catalog_jwks).await;
    let state = state_with_registry(JwtAuthConfig {
        providers: vec![JwtProviderConfig {
            // This is exactly the catalog cache identity generated before
            // static identities moved into their own generated domain.
            name: format!("catalog:colliding_idp:{catalog_jwks_uri}"),
            jwks_url: static_jwks_uri,
            issuer: "https://static-collision-idp.example/".into(),
            audience: "static-api".into(),
            tenant_id: 1,
            revocation_url: None,
            revocation_poll_secs: 30,
            revocation_fail_closed: false,
        }],
        ..loopback_jwks_config()
    })
    .await;
    let su = superuser();

    ddl_ok(&state, &su, "CREATE TENANT catalog_tenant ID 42").await;
    ddl_ok(
        &state,
        &su,
        &format!(
            "CREATE OIDC PROVIDER colliding_idp \
             ISSUER '{catalog_issuer}' \
             JWKS_URI '{catalog_jwks_uri}' \
             AUDIENCE 'catalog-api' \
             TENANT 42 \
             CLAIM MAPPING WHEN sub = '*' SET DEFAULT_DATABASE = 0"
        ),
    )
    .await;

    let err = verify_bearer_token(&state, &token, PEER, SESSION)
        .await
        .expect_err("catalog verification must not reuse the static provider key");
    assert_generic_oidc_authentication_failure(err);
}

#[tokio::test]
async fn catalog_authentication_failures_are_client_indistinguishable() {
    let issuer = "https://generic-auth-failure-idp.example/";
    let (jwks, valid_token) = signed_jwt_fixture(issuer, "expected-audience", 999);
    let jwks_uri = spawn_static_jwks(jwks).await;
    let (_, unknown_issuer_token) = signed_jwt_fixture(
        "https://unknown-auth-failure-idp.example/",
        "expected-audience",
        999,
    );
    let (_, wrong_audience_token) = signed_jwt_fixture(issuer, "wrong-audience", 999);
    let (expired_jwks, expired_token) =
        signed_jwt_fixture_with_expiry(issuer, "expired-audience", 999, 1);
    let expired_jwks_uri = spawn_static_jwks(expired_jwks).await;
    let state = state_with_registry(loopback_jwks_config()).await;
    let su = superuser();

    ddl_ok(&state, &su, "CREATE TENANT auth_failure ID 42").await;
    ddl_ok(
        &state,
        &su,
        &format!(
            "CREATE OIDC PROVIDER auth_failure_idp \
             ISSUER '{issuer}' \
             JWKS_URI '{jwks_uri}' \
             AUDIENCE 'expected-audience' \
             TENANT 42 \
             CLAIM MAPPING WHEN sub = '*' SET DEFAULT_DATABASE = 0"
        ),
    )
    .await;
    ddl_ok(
        &state,
        &su,
        &format!(
            "CREATE OIDC PROVIDER expired_auth_failure_idp \
             ISSUER '{issuer}' \
             JWKS_URI '{expired_jwks_uri}' \
             AUDIENCE 'expired-audience' \
             TENANT 42 \
             CLAIM MAPPING WHEN sub = '*' SET DEFAULT_DATABASE = 0"
        ),
    )
    .await;

    let forged_token = forged_signature(&valid_token);
    let errors = [
        verify_bearer_token(&state, &unknown_issuer_token, PEER, SESSION)
            .await
            .expect_err("an unknown issuer must be rejected"),
        verify_bearer_token(&state, &wrong_audience_token, PEER, SESSION)
            .await
            .expect_err("a wrong audience must be rejected"),
        verify_bearer_token(&state, &forged_token, PEER, SESSION)
            .await
            .expect_err("an invalid signature must be rejected"),
        verify_bearer_token(&state, &expired_token, PEER, SESSION)
            .await
            .expect_err("an expired token must be rejected"),
    ]
    .map(assert_generic_oidc_authentication_failure);
    assert_eq!(
        errors[0], errors[1],
        "unknown issuer and wrong audience must expose the same client error"
    );
    assert_eq!(
        errors[1], errors[2],
        "wrong audience and invalid signature must expose the same client error"
    );
    assert_eq!(
        errors[2], errors[3],
        "invalid signature and expiry must expose the same client error"
    );
}

#[tokio::test]
async fn catalog_provider_cache_identity_frames_name_and_uri() {
    let issuer = "https://catalog-framing-idp.example/";
    let (first_jwks, first_token) = signed_jwt_fixture(issuer, "catalog-api", 999);
    let (second_jwks, second_token) = signed_jwt_fixture(issuer, "catalog-api", 999);
    let first_jwks_uri = spawn_static_jwks(first_jwks).await;
    let second_jwks_uri = spawn_static_jwks(second_jwks).await;
    let first_provider_name = "alpha";
    let first_provider_uri = format!("{first_jwks_uri}?redirect=:{second_jwks_uri}");
    let second_provider_name = format!("{first_provider_name}:{first_jwks_uri}?redirect=");

    assert_eq!(
        format!("catalog:{first_provider_name}:{first_provider_uri}"),
        format!("catalog:{second_provider_name}:{second_jwks_uri}"),
        "fixture tuples must collide under the legacy concatenated cache identity"
    );

    let registry = JwksRegistry::init(JwtAuthConfig::default(), loopback_egress())
        .await
        .expect("test JWKS registry must initialize");

    registry
        .validate_with_catalog_provider(first_provider_name, &first_provider_uri, &first_token)
        .await
        .expect("first catalog provider must validate with its own JWKS key");
    registry
        .validate_with_catalog_provider(&second_provider_name, &second_jwks_uri, &second_token)
        .await
        .expect("second catalog provider must not reuse the first provider cache entry");
}

#[tokio::test]
async fn authenticated_token_is_rejected_when_provider_tenant_was_dropped() {
    let issuer = "https://dropped-tenant-idp.example/";
    let (jwks, token) = signed_jwt_fixture(issuer, "nodedb-api", 999);
    let jwks_uri = spawn_static_jwks(jwks).await;
    let state = state_with_registry(loopback_jwks_config()).await;
    let su = superuser();

    ddl_ok(&state, &su, "CREATE TENANT removed_tenant ID 42").await;
    ddl_ok(
        &state,
        &su,
        &format!(
            "CREATE OIDC PROVIDER removed_tenant_idp \
             ISSUER '{issuer}' \
             JWKS_URI '{jwks_uri}' \
             AUDIENCE 'nodedb-api' \
             TENANT 42 \
             CLAIM MAPPING WHEN sub = '*' SET DEFAULT_DATABASE = 0"
        ),
    )
    .await;
    ddl_ok(&state, &su, "DROP TENANT removed_tenant").await;

    let err = verify_bearer_token(&state, &forged_signature(&token), PEER, SESSION)
        .await
        .expect_err("an unauthenticated token must fail before tenant-state validation");
    assert_generic_oidc_authentication_failure(err);

    let err = verify_bearer_token(&state, &token, PEER, SESSION)
        .await
        .expect_err("a token bound to a dropped tenant must fail closed");
    assert!(matches!(
        err,
        nodedb::Error::OidcProviderTenantUnavailable { tenant_id: 42 }
    ));
}

#[tokio::test]
async fn catalog_providers_with_shared_issuer_route_by_audience() {
    let issuer = "https://shared-catalog-idp.example/";
    let (jwks, token) = signed_jwt_fixture(issuer, "tenant-b-api", 999);
    let jwks_uri = spawn_static_jwks(jwks).await;
    let state = state_with_registry(loopback_jwks_config()).await;
    let su = superuser();

    ddl_ok(&state, &su, "CREATE TENANT alpha ID 42").await;
    ddl_ok(&state, &su, "CREATE TENANT beta ID 43").await;
    for (name, audience, tenant_id) in [
        ("alpha_idp", "tenant-a-api", 42),
        ("beta_idp", "tenant-b-api", 43),
    ] {
        ddl_ok(
            &state,
            &su,
            &format!(
                "CREATE OIDC PROVIDER {name} \
                 ISSUER '{issuer}' \
                 JWKS_URI '{jwks_uri}' \
                 AUDIENCE '{audience}' \
                 TENANT {tenant_id} \
                 CLAIM MAPPING WHEN sub = '*' SET DEFAULT_DATABASE = 0"
            ),
        )
        .await;
    }

    let (identity, _claims) = verify_bearer_token(&state, &token, PEER, SESSION)
        .await
        .expect("issuer and audience must select the tenant-b provider");
    assert_eq!(identity.tenant_id.as_u64(), 43);
}

/// A provider record without `tenant_id` fails to decode.
#[test]
fn catalog_provider_without_tenant_binding_does_not_decode() {
    let unbound = ProviderWithoutTenant {
        provider_name: "unbound_idp".into(),
        issuer: "https://unbound-idp.example/".into(),
        jwks_uri: "http://localhost:1/jwks.json".into(),
        audience: Some("nodedb-api".into()),
        claim_mapping: vec![
            nodedb::control::security::catalog::oidc_providers::StoredClaimMappingRule {
                claim_name: "sub".into(),
                claim_value: "*".into(),
                default_database: Some(0),
                add_databases: vec![],
                add_roles: vec![],
            },
        ],
        created_at_lsn: 0,
    };
    let encoded = zerompk::to_msgpack_vec(&unbound).expect("unbound provider must serialize");
    assert!(
        zerompk::from_msgpack::<
            nodedb::control::security::catalog::oidc_providers::StoredOidcProvider,
        >(&encoded)
        .is_err(),
        "a provider record without tenant_id must not decode"
    );
}

#[test]
fn claim_mapping_apply_function_is_public() {
    let _ = apply_claim_mapping;
}

#[tokio::test]
async fn create_oidc_provider_rejects_route_collision_with_static_provider() {
    let issuer = "https://static-catalog-collision.example/";
    let (jwks, _) = signed_jwt_fixture(issuer, "static-api", 1);
    let jwks_uri = spawn_static_jwks(jwks).await;
    let state = state_with_registry(JwtAuthConfig {
        providers: vec![JwtProviderConfig {
            name: "corp_static".into(),
            jwks_url: jwks_uri.clone(),
            issuer: issuer.into(),
            audience: "static-api".into(),
            tenant_id: 42,
            revocation_url: None,
            revocation_poll_secs: 30,
            revocation_fail_closed: false,
        }],
        ..loopback_jwks_config()
    })
    .await;
    let su = superuser();
    ddl_ok(&state, &su, "CREATE TENANT corp ID 42").await;

    // Duplicate exact (issuer, audience) collides with SQLSTATE 42710.
    let dup = ddl_err(
        &state,
        &su,
        &format!(
            "CREATE OIDC PROVIDER dup_idp \
             ISSUER '{issuer}' \
             JWKS_URI '{jwks_uri}' \
             AUDIENCE 'static-api' \
             TENANT 42"
        ),
    )
    .await;
    assert!(dup.contains("42710"), "expected SQLSTATE 42710, got: {dup}");

    // Wildcard (no audience) collides with static exact route on same issuer.
    let wild = ddl_err(
        &state,
        &su,
        &format!(
            "CREATE OIDC PROVIDER wild_idp \
             ISSUER '{issuer}' \
             JWKS_URI '{jwks_uri}' \
             TENANT 42"
        ),
    )
    .await;
    assert!(
        wild.contains("42710"),
        "expected SQLSTATE 42710, got: {wild}"
    );

    // Distinct non-empty audience on same issuer is permitted.
    ddl_ok(
        &state,
        &su,
        &format!(
            "CREATE OIDC PROVIDER other_aud_idp \
             ISSUER '{issuer}' \
             JWKS_URI '{jwks_uri}' \
             AUDIENCE 'catalog-api' \
             TENANT 42 \
             CLAIM MAPPING WHEN sub = '*' SET DEFAULT_DATABASE = 0"
        ),
    )
    .await;
}

#[tokio::test]
async fn unified_bearer_routing_works_across_http_and_native_and_rejects_cross_source_collision() {
    let static_issuer = "https://unified-static.example/";
    let catalog_issuer = "https://unified-catalog.example/";
    let collide_issuer = "https://unified-collide.example/";

    let (static_jwks, static_token) = signed_jwt_fixture(static_issuer, "static-api", 999);
    let (catalog_jwks, catalog_token) = signed_jwt_fixture(catalog_issuer, "catalog-api", 999);
    let (collide_jwks, collide_token) = signed_jwt_fixture(collide_issuer, "shared-api", 999);

    let static_uri = spawn_static_jwks(static_jwks).await;
    let catalog_uri = spawn_static_jwks(catalog_jwks).await;
    let collide_uri = spawn_static_jwks(collide_jwks).await;

    let state = state_with_registry(JwtAuthConfig {
        providers: vec![
            JwtProviderConfig {
                name: "static_idp".into(),
                jwks_url: static_uri,
                issuer: static_issuer.into(),
                audience: "static-api".into(),
                tenant_id: 42,
                revocation_url: None,
                revocation_poll_secs: 30,
                revocation_fail_closed: false,
            },
            JwtProviderConfig {
                name: "collide_static".into(),
                jwks_url: collide_uri.clone(),
                issuer: collide_issuer.into(),
                audience: "shared-api".into(),
                tenant_id: 42,
                revocation_url: None,
                revocation_poll_secs: 30,
                revocation_fail_closed: false,
            },
        ],
        ..loopback_jwks_config()
    })
    .await;
    let su = superuser();
    ddl_ok(&state, &su, "CREATE TENANT unified_t ID 42").await;
    ddl_ok(
        &state,
        &su,
        &format!(
            "CREATE OIDC PROVIDER catalog_idp \
             ISSUER '{catalog_issuer}' \
             JWKS_URI '{catalog_uri}' \
             AUDIENCE 'catalog-api' \
             TENANT 42 \
             CLAIM MAPPING WHEN sub = '*' SET DEFAULT_DATABASE = 0"
        ),
    )
    .await;

    // 1. Native OidcBearer verifies a static provider token.
    let (native_static_id, _) = verify_bearer_token(&state, &static_token, PEER, SESSION)
        .await
        .expect("native OidcBearer must verify static provider");
    assert_eq!(native_static_id.tenant_id.as_u64(), 42);

    // 2. HTTP/WS authenticate_bearer_jwt verifies a catalog provider token.
    let (http_catalog_id, _) = authenticate_bearer_jwt(&state, &catalog_token, PEER, SESSION)
        .await
        .expect("authenticate_bearer_jwt must verify catalog provider");
    assert_eq!(http_catalog_id.tenant_id.as_u64(), 42);
    assert_eq!(
        http_catalog_id.default_database,
        Some(nodedb_types::DatabaseId::DEFAULT)
    );

    // 3. Inject pre-existing cross-source duplicate (iss, aud) directly into catalog.
    state
        .credentials
        .catalog()
        .put_oidc_provider(&StoredOidcProvider {
            provider_name: "collide_catalog".into(),
            issuer: collide_issuer.into(),
            jwks_uri: collide_uri,
            audience: Some("shared-api".into()),
            tenant_id: 42,
            claim_mapping: vec![StoredClaimMappingRule {
                claim_name: "sub".into(),
                claim_value: "*".into(),
                default_database: Some(0),
                add_databases: Vec::new(),
                add_roles: Vec::new(),
            }],
            revocation_url: None,
            revocation_poll_secs: 0,
            revocation_fail_closed: false,
            created_at_lsn: 0,
            revocation_url: None,
            revocation_poll_secs: 0,
            revocation_fail_closed: false,
        })
        .expect("seed colliding catalog provider");

    assert!(
        authenticate_bearer_jwt(&state, &collide_token, PEER, SESSION)
            .await
            .is_none(),
        "authenticate_bearer_jwt must fail closed on cross-source collision"
    );
    let err = verify_bearer_token(&state, &collide_token, PEER, SESSION)
        .await
        .expect_err("verify_bearer_token must fail closed on cross-source collision");
    assert_generic_oidc_authentication_failure(err);
}
