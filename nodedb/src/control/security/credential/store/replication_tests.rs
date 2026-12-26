use super::{
    super::core::{assert_bad_request, assert_user_unchanged},
    CredentialStore,
};

use crate::control::security::identity::Role;
use crate::control::security::sessions::{KillReason, SessionParams, SessionRegistry};
use crate::types::TenantId;

fn registered(store: &CredentialStore, user_id: u64) -> tokio::sync::watch::Receiver<KillReason> {
    let registry = std::sync::Arc::new(SessionRegistry::new());
    store.set_session_registry(std::sync::Arc::clone(&registry));
    registry
        .register(
            "s1",
            &SessionParams {
                user_id,
                username: "u".into(),
                db_user: "u".into(),
                peer_addr: "127.0.0.1:5000".into(),
                protocol: "native".into(),
                auth_method: "password".into(),
                tenant_id: 9,
                credential_version: 0,
                current_database: None,
                token_expiry_ms: None,
                api_key_id: None,
                token_claims: None,
            },
        )
        .expect("register session")
}

#[test]
fn a_replicated_deactivation_ends_the_users_sessions() {
    let store = CredentialStore::new().expect("in-memory credential store");
    let user_id = store
        .create_user(
            "deactivated",
            "password",
            TenantId::new(9),
            vec![Role::ReadWrite],
        )
        .expect("create user");
    let kill = registered(&store, user_id);
    let mut stored = store
        .get_user("deactivated")
        .expect("user exists")
        .to_stored();
    stored.is_active = false;

    store.install_replicated_user(
        &stored,
        Some(crate::control::security::buses::SessionInvalidationReason::RoleAltered),
    );

    assert_eq!(*kill.borrow(), KillReason::UserDropped);
}

#[test]
fn a_replicated_role_change_leaves_sessions_open() {
    let store = CredentialStore::new().expect("in-memory credential store");
    let user_id = store
        .create_user(
            "altered",
            "password",
            TenantId::new(9),
            vec![Role::ReadWrite],
        )
        .expect("create user");
    let kill = registered(&store, user_id);
    let stored = store.get_user("altered").expect("user exists").to_stored();

    store.install_replicated_user(
        &stored,
        Some(crate::control::security::buses::SessionInvalidationReason::RoleAltered),
    );

    assert_eq!(*kill.borrow(), KillReason::Alive);
}

/// The bootstrap superuser can hold another id here than in the entry.
#[test]
fn a_replicated_deactivation_under_another_id_ends_the_local_sessions() {
    let store = CredentialStore::new().expect("in-memory credential store");
    let user_id = store
        .create_user(
            "rekeyed",
            "password",
            TenantId::new(9),
            vec![Role::Superuser],
        )
        .expect("create user");
    let kill = registered(&store, user_id);
    let mut stored = store.get_user("rekeyed").expect("user exists").to_stored();
    stored.user_id = user_id + 6;
    stored.is_active = false;

    store.install_replicated_user(&stored, None);

    assert_eq!(*kill.borrow(), KillReason::UserDropped);
}

#[test]
fn a_replicated_drop_ends_the_users_sessions() {
    let store = CredentialStore::new().expect("in-memory credential store");
    let user_id = store
        .create_user(
            "dropped",
            "password",
            TenantId::new(9),
            vec![Role::ReadWrite],
        )
        .expect("create user");
    let kill = registered(&store, user_id);

    store.install_replicated_drop("dropped");

    assert_eq!(*kill.borrow(), KillReason::UserDropped);
}

#[test]
fn prepare_user_rejects_empty_password_without_id_allocation_or_proposal() {
    let store = CredentialStore::new().expect("in-memory credential store");
    let next_user_id = *store.next_user_id.read();

    let error = store
        .prepare_user(
            "replicated-empty",
            "",
            TenantId::new(9),
            vec![Role::ReadWrite],
        )
        .expect_err("empty password must not produce a replicated user proposal");

    assert_bad_request(error);
    assert!(store.get_user("replicated-empty").is_none());
    assert_eq!(
        *store.next_user_id.read(),
        next_user_id,
        "rejected proposal preparation must not allocate a user ID"
    );
    assert!(
        store
            .catalog()
            .get_user("replicated-empty")
            .expect("read catalog")
            .is_none(),
        "proposal preparation must not write the catalog"
    );
}

#[test]
fn prepare_user_update_rejects_empty_password_without_source_state_or_version_mutation() {
    let store = CredentialStore::new().expect("in-memory credential store");
    let user_id = store
        .create_user(
            "replicated-update",
            "old-password",
            TenantId::new(9),
            vec![Role::ReadWrite],
        )
        .expect("create user");
    store
        .set_must_change_password("replicated-update", true)
        .expect("set password policy");
    let before = store
        .get_user("replicated-update")
        .expect("created user must exist");
    let version = store.current_version(user_id);

    let error = store
        .prepare_user_update("replicated-update", Some(""), None)
        .expect_err("empty password must not produce an update proposal");

    assert_bad_request(error);
    let after = store
        .get_user("replicated-update")
        .expect("source user must remain present");
    assert_user_unchanged(&before, &after);
    assert_eq!(store.current_version(user_id), version);
}

#[test]
fn prepare_user_update_rejects_service_account_password_without_proposal_or_source_mutation() {
    let store = CredentialStore::new().expect("in-memory credential store");
    let user_id = store
        .create_service_account(
            "replicated-api",
            TenantId::new(9),
            vec![Role::ReadWrite],
            vec![],
        )
        .expect("create service account");
    let before = store
        .get_user("replicated-api")
        .expect("created service account must exist");
    let version = store.current_version(user_id);

    let error = store
        .prepare_user_update("replicated-api", Some("non-empty-password"), None)
        .expect_err("service account password update must not produce a proposal");

    assert_bad_request(error);
    let after = store
        .get_user("replicated-api")
        .expect("source service account must remain present");
    assert!(after.is_service_account);
    assert!(after.password_hash.is_empty());
    assert!(after.scram_salt.is_empty());
    assert!(after.scram_salted_password.is_empty());
    assert_user_unchanged(&before, &after);
    assert_eq!(store.current_version(user_id), version);
}

#[test]
fn replicated_user_next_id_survives_restart_without_id_reuse() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("system.redb");

    let leader_user = CredentialStore::new()
        .expect("leader store")
        .prepare_user(
            "replicated-bob",
            &uuid::Uuid::new_v4().to_string(),
            TenantId::new(1),
            vec![Role::ReadOnly],
        )
        .expect("prepare leader user");
    let mut high_replicated = leader_user;
    high_replicated.user_id = 42;

    {
        let follower = CredentialStore::open(&path).expect("open follower");
        crate::control::catalog_entry::apply::user::put(&high_replicated, follower.catalog())
            .expect("apply replicated user");
        follower.install_replicated_user(&high_replicated, None);
        assert_eq!(
            follower
                .catalog()
                .load_next_user_id()
                .expect("redb next_user_id"),
            43
        );
    }

    let restarted = CredentialStore::open(&path).expect("reopen after restart");
    assert_eq!(*restarted.next_user_id.read(), 43);
    let allocated_id = restarted
        .create_user(
            "local-after-restart",
            &uuid::Uuid::new_v4().to_string(),
            TenantId::new(1),
            vec![Role::ReadOnly],
        )
        .expect("create user after restart");
    assert_eq!(allocated_id, 43);
}
