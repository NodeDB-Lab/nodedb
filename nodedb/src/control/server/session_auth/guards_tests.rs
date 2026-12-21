use std::sync::Arc;

use nodedb_types::DatabaseId;

use crate::bridge::dispatch::Dispatcher;
use crate::control::security::auth_context::AuthStatus;
use crate::control::security::identity::{
    AuthMethod, AuthenticatedIdentity, CatalogPrincipal, DatabaseSet, Role,
};
use crate::control::security::tls_policy::{TlsPolicyConfig, TlsVersion};
use crate::types::TenantId;
use crate::wal::WalManager;

use super::*;

/// Returns the state plus the backing `TempDir` guard — the caller must
/// keep the guard alive for as long as `state` is in use.
fn test_state(config: TlsPolicyConfig) -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("create test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new_with_tls_policy_config(dispatcher, wal, config)
        .expect("construct shared state");
    (state, dir)
}

/// An entry names no auth method. A number refuses an OIDC identity with
/// that number, and a subject refuses a token with no `user_id` claim.
#[test]
fn a_user_entry_refuses_by_number_across_auth_methods_and_by_subject() {
    let (state, _dir) = test_state(tls_policy_config(false, "1.2", false));
    let oidc = |user_id: u64, username: &str| {
        AuthenticatedIdentity::new_regular(
            user_id,
            username,
            TenantId::new(1),
            AuthMethod::OidcBearer,
            vec![Role::ReadWrite],
            None,
            DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
        )
    };
    let peer = "10.0.0.1:1";
    state
        .blacklist
        .blacklist_user("77", "abuse", "admin", 0)
        .expect("blacklist a number");
    state
        .blacklist
        .blacklist_user("sub-a", "abuse", "admin", 0)
        .expect("blacklist a subject");

    assert!(check_blacklist(&state, &oidc(77, "sub-x"), peer).is_err());
    assert!(check_blacklist(&state, &oidc(0, "sub-a"), peer).is_err());
    assert!(check_blacklist(&state, &oidc(0, "sub-b"), peer).is_ok());
    // A subject never stands in for a number the identity carries.
    assert!(check_blacklist(&state, &oidc(78, "sub-a"), peer).is_ok());
}

#[test]
fn check_blacklist_isolates_auth_user_suspension_by_tenant_and_provider() {
    use crate::control::security::jit::auth_user::{AuthUserRecord, LOCAL_PROVIDER};
    use std::collections::HashMap;

    let (state, _dir) = test_state(tls_policy_config(false, "1.2", false));
    let key_t1_idp_a = namespaced_auth_user_key(1, "https://idp-a.example", "42");
    state
        .auth_users
        .upsert(AuthUserRecord {
            id: key_t1_idp_a,
            username: "alice".into(),
            email: String::new(),
            tenant_id: 1,
            provider: "https://idp-a.example".into(),
            first_seen: 0,
            last_seen: 0,
            is_active: false,
            status: AuthStatus::Suspended,
            is_external: true,
            synced_claims: HashMap::new(),
            escalation_suspensions: 0,
        })
        .expect("upsert suspended user");

    let make_id = |tenant_id: u64, method: AuthMethod, provider: Option<&str>| {
        let mut id = AuthenticatedIdentity::new_regular(
            42,
            "alice",
            TenantId::new(tenant_id),
            method,
            vec![Role::ReadWrite],
            None,
            DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
        );
        if let Some(p) = provider {
            id = id.with_auth_provider(p);
        }
        id
    };

    assert!(
        check_blacklist(
            &state,
            &make_id(1, AuthMethod::OidcBearer, Some("https://idp-a.example")),
            "10.0.0.1:1"
        )
        .is_err()
    );
    assert!(
        check_blacklist(
            &state,
            &make_id(1, AuthMethod::OidcBearer, Some("https://idp-b.example")),
            "10.0.0.1:1"
        )
        .is_ok()
    );
    assert!(
        check_blacklist(
            &state,
            &make_id(2, AuthMethod::OidcBearer, Some("https://idp-a.example")),
            "10.0.0.1:1"
        )
        .is_ok()
    );
    let local = make_id(1, AuthMethod::ScramSha256, None);
    assert_eq!(local.auth_user_provider(), LOCAL_PROVIDER);
    assert!(check_blacklist(&state, &local, "10.0.0.1:1").is_ok());
}

fn tls_policy_config(enabled: bool, min: &str, reject_cleartext: bool) -> TlsPolicyConfig {
    TlsPolicyConfig {
        enabled,
        min_tls_version: min.into(),
        reject_cleartext,
    }
}

fn regular_identity() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        9301,
        "regular-user",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    )
}

/// A real superuser — `new_regular` strips the superuser role by design,
/// so the carve-out can only be exercised through a catalog principal.
fn superuser_identity() -> AuthenticatedIdentity {
    AuthenticatedIdentity::from_catalog_principal(CatalogPrincipal {
        user_id: 9302,
        username: "root".into(),
        tenant_id: TenantId::new(1),
        auth_method: AuthMethod::ScramSha256,
        roles: vec![Role::Superuser],
        is_superuser: true,
        default_database: None,
        accessible_databases: DatabaseSet::All,
    })
}

fn rejection_reason(error: &crate::Error) -> String {
    match error {
        crate::Error::RejectedAuthz { resource, .. } => resource.clone(),
        other => panic!("expected an authz rejection, got {other:?}"),
    }
}

#[test]
fn cleartext_is_refused_when_the_policy_rejects_it() {
    let (state, _dir) = test_state(tls_policy_config(true, "1.2", true));
    let identity = regular_identity();

    let error = check_transport_security(
        &state,
        &identity,
        TransportSecurity::Cleartext,
        "10.0.0.1:5432",
    )
    .expect_err("a plaintext connection must be refused");
    assert_eq!(
        rejection_reason(&error),
        "cleartext connections rejected by TLS policy"
    );
}

#[test]
fn cleartext_is_allowed_when_the_policy_does_not_reject_it() {
    let (state, _dir) = test_state(tls_policy_config(true, "1.2", false));
    let identity = regular_identity();

    check_transport_security(
        &state,
        &identity,
        TransportSecurity::Cleartext,
        "10.0.0.1:5432",
    )
    .expect("a plaintext connection must be admitted when cleartext is permitted");
}

/// The carve-out, pinned end-to-end: `reject_cleartext` refuses the
/// regular identity and admits the superuser on the same connection.
#[test]
fn the_superuser_carve_out_covers_cleartext_only() {
    let (state, _dir) = test_state(tls_policy_config(true, "1.3", true));

    assert!(
        check_transport_security(
            &state,
            &regular_identity(),
            TransportSecurity::Cleartext,
            "10.0.0.1:5432",
        )
        .is_err()
    );
    check_transport_security(
        &state,
        &superuser_identity(),
        TransportSecurity::Cleartext,
        "10.0.0.1:5432",
    )
    .expect("a superuser keeps a cleartext way in");

    // ...but not below the minimum version.
    let error = check_transport_security(
        &state,
        &superuser_identity(),
        TransportSecurity::Tls(TlsVersion::Tls1_2),
        "10.0.0.1:5432",
    )
    .expect_err("a superuser on an obsolete TLS version must still be refused");
    assert_eq!(
        rejection_reason(&error),
        "TLS 1.2 is below the required minimum TLS 1.3"
    );
}

#[test]
fn tls_below_the_minimum_is_refused_and_at_or_above_is_allowed() {
    let (state, _dir) = test_state(tls_policy_config(true, "1.3", false));
    let identity = regular_identity();

    assert!(
        check_transport_security(
            &state,
            &identity,
            TransportSecurity::Tls(TlsVersion::Tls1_2),
            "10.0.0.1:5432",
        )
        .is_err()
    );
    check_transport_security(
        &state,
        &identity,
        TransportSecurity::Tls(TlsVersion::Tls1_3),
        "10.0.0.1:5432",
    )
    .expect("a connection at the minimum must be admitted");
}

#[test]
fn an_unidentifiable_tls_connection_fails_closed() {
    let (state, _dir) = test_state(tls_policy_config(true, "1.2", false));

    let error = check_transport_security(
        &state,
        &regular_identity(),
        TransportSecurity::TlsUnidentified,
        "10.0.0.1:5432",
    )
    .expect_err("an unrankable TLS connection must not be admitted");
    assert_eq!(
        rejection_reason(&error),
        "negotiated TLS version could not be identified"
    );
}

/// The knob is not inert: the very same connection is refused or admitted
/// depending only on what the server config said, and nothing is enforced
/// at all while `enabled` is false.
#[test]
fn configured_policy_reaches_shared_state_and_changes_the_outcome() {
    let identity = regular_identity();
    let connection = TransportSecurity::Tls(TlsVersion::Tls1_2);

    let (strict, _dir_a) = test_state(tls_policy_config(true, "1.3", true));
    assert!(
        check_transport_security(&strict, &identity, connection, "10.0.0.1:5432").is_err(),
        "min_tls_version = 1.3 must refuse a TLS 1.2 connection"
    );

    let (relaxed, _dir_b) = test_state(tls_policy_config(true, "1.2", true));
    assert!(
        check_transport_security(&relaxed, &identity, connection, "10.0.0.1:5432").is_ok(),
        "min_tls_version = 1.2 must admit the same connection"
    );

    let (disabled, _dir_c) = test_state(tls_policy_config(false, "1.3", true));
    assert!(check_transport_security(&disabled, &identity, connection, "10.0.0.1:5432").is_ok());
    assert!(
        check_transport_security(
            &disabled,
            &identity,
            TransportSecurity::Cleartext,
            "10.0.0.1:5432"
        )
        .is_ok(),
        "a disabled policy must refuse nothing, including cleartext"
    );
}

/// The out-of-the-box server enforces nothing, so no existing plaintext
/// deployment changes behaviour by upgrading.
#[test]
fn the_default_configuration_admits_plaintext() {
    let (state, _dir) = test_state(TlsPolicyConfig::default());
    assert!(
        check_transport_security(
            &state,
            &regular_identity(),
            TransportSecurity::Cleartext,
            "10.0.0.1:5432",
        )
        .is_ok()
    );
}

/// An unparseable minimum is a load-time failure, not a silent default:
/// state construction — which is what production startup runs — errors.
#[test]
fn an_unparseable_min_version_fails_state_construction() {
    let dir = tempfile::tempdir().expect("create test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);

    let result = SharedState::new_with_tls_policy_config(
        dispatcher,
        wal,
        tls_policy_config(true, "1.2 or better", true),
    );
    assert!(
        matches!(result, Err(crate::Error::Config { .. })),
        "an unparseable min_tls_version must fail startup"
    );
}
