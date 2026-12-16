// SPDX-License-Identifier: BUSL-1.1

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::apikey::CreateKeyParams;
use crate::control::security::identity::{DatabaseSet, Role};
use crate::control::security::redaction::{RedactionMode, RedactionPolicy, RedactionRule};
use crate::wal::WalManager;

fn test_state() -> (tempfile::TempDir, Arc<SharedState>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("change-read-gate.wal")).expect("wal"),
    );
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    (dir, state)
}

#[test]
fn oidc_token_expiry_halts_delivery_identity_when_expired() {
    let (_dir, state) = test_state();
    let tenant = TenantId::new(1);

    let valid = AuthenticatedIdentity::new_regular(
        101,
        "oidc-reader",
        tenant,
        AuthMethod::OidcBearer,
        vec![Role::ReadOnly],
        None,
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    )
    .with_token_expiry_ms(now_ms().saturating_add(60_000));
    assert!(
        current_delivery_identity(&state, &valid).is_some(),
        "unexpired OIDC token must remain valid"
    );

    let expired = valid.with_token_expiry_ms(now_ms().saturating_sub(1));
    assert!(
        current_delivery_identity(&state, &expired).is_none(),
        "expired OIDC token must be rejected on open feeds"
    );

    let exact_boundary = AuthenticatedIdentity::new_regular(
        102,
        "oidc-boundary",
        tenant,
        AuthMethod::OidcBearer,
        vec![Role::ReadOnly],
        None,
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    )
    .with_token_expiry_ms(0);
    assert!(
        current_delivery_identity(&state, &exact_boundary).is_none(),
        "epoch-0 expiry must already be expired"
    );
}

#[test]
fn stored_user_revocation_and_deactivation_refresh_on_delivery_identity() {
    let (_dir, state) = test_state();
    let tenant = TenantId::new(1);
    let user_id = state
        .credentials
        .create_service_account(
            "feed-sa",
            tenant,
            vec![Role::ReadOnly],
            vec![DatabaseId::DEFAULT],
        )
        .expect("create service account");
    let token = state
        .api_keys
        .create_key(
            CreateKeyParams {
                username: "feed-sa",
                user_id,
                tenant_id: tenant,
                expires_secs: 0,
                scope: vec![],
                accessible_databases: vec![DatabaseId::DEFAULT],
            },
            Some(state.credentials.catalog()),
        )
        .expect("create api key");
    let key_record = state.api_keys.verify_key(&token).expect("api key record");
    let identity = state.api_keys.to_identity(
        &key_record,
        vec![Role::ReadOnly],
        false,
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    );

    let refreshed = current_delivery_identity(&state, &identity).expect("active user valid");
    assert_eq!(refreshed.roles, vec![Role::ReadOnly]);

    // Role change takes effect immediately on re-resolution.
    state
        .credentials
        .update_roles("feed-sa", vec![Role::Custom("restricted".into())])
        .expect("update roles");
    let after_role_change =
        current_delivery_identity(&state, &identity).expect("role change still active");
    assert_eq!(
        after_role_change.roles,
        vec![Role::Custom("restricted".into())]
    );

    // User deactivation/drop halts open-feed delivery.
    state
        .credentials
        .drop_user("feed-sa")
        .expect("drop service account");
    assert!(
        current_delivery_identity(&state, &identity).is_none(),
        "dropped/deactivated user must halt delivery"
    );
}

#[tokio::test]
async fn primary_key_redaction_refuses_change_feed_while_non_pk_redaction_allows() {
    let (_dir, state) = test_state();
    let tenant = TenantId::new(1);
    let identity = AuthenticatedIdentity::new_regular(
        77,
        "redacted-reader",
        tenant,
        AuthMethod::Trust,
        vec![Role::ReadOnly],
        None,
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    );

    state.redaction.create_policy(RedactionPolicy {
        name: "mask_ssn".into(),
        tenant_id: tenant.as_u64(),
        collection: "users".into(),
        display_collection: "users".into(),
        for_role: "readonly".into(),
        rules: vec![RedactionRule {
            field: "ssn".into(),
            mode: RedactionMode::Mask("***".into()),
        }],
    });
    assert!(
        gate_change_collection(
            &state,
            &identity,
            DatabaseId::DEFAULT,
            "users",
            "LIVE SELECT"
        )
        .await
        .is_ok(),
        "non-PK column redaction must still permit metadata-only change feeds"
    );

    state.redaction.create_policy(RedactionPolicy {
        name: "mask_pk".into(),
        tenant_id: tenant.as_u64(),
        collection: "users".into(),
        display_collection: "users".into(),
        for_role: "readonly".into(),
        rules: vec![RedactionRule {
            field: "id".into(),
            mode: RedactionMode::Hash,
        }],
    });
    let err = gate_change_collection(
        &state,
        &identity,
        DatabaseId::DEFAULT,
        "users",
        "LIVE SELECT",
    )
    .await
    .expect_err("redacted primary key must refuse change feed");
    assert_eq!(err.sqlstate, FEATURE_NOT_SUPPORTED);
}

#[test]
fn catalog_read_error_refuses_change_feed_admission() {
    let (_dir, state) = test_state();
    state
        .credentials
        .catalog()
        .fail_next_collection_read_for_test();
    let result = refuse_if_primary_key_redacted(
        &state,
        DatabaseId::DEFAULT,
        TenantId::new(1),
        "users",
        &["readonly".to_string()],
        "LIVE SELECT",
    );
    assert!(
        result.is_err(),
        "an unreadable collection definition must refuse the feed"
    );
    assert!(
        collection_primary_key_columns(
            state.credentials.catalog(),
            DatabaseId::DEFAULT,
            1,
            "users"
        )
        .is_ok(),
        "a readable catalog with no such collection yields the built-in names"
    );
}
