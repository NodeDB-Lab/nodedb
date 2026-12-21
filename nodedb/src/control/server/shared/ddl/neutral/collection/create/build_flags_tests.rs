//! Collection name validation tests.

use super::{resolve_crdt_flag, validate_crdt_signing_storage};

fn opts(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

#[test]
fn crdt_true_on_document_collection_resolves_true() {
    let options = opts(&[("crdt", "true")]);
    let flag = resolve_crdt_flag(&options, &nodedb_types::CollectionType::document())
        .expect("crdt=true on a document collection must resolve");
    assert!(flag);
}

#[test]
fn crdt_true_on_non_document_collection_rejected() {
    let options = opts(&[("crdt", "true")]);
    let err = resolve_crdt_flag(&options, &nodedb_types::CollectionType::columnar())
        .expect_err("crdt=true on a non-document collection must be rejected");
    assert_eq!(err.sqlstate, "42601");
}

#[test]
fn crdt_garbage_value_rejected() {
    let options = opts(&[("crdt", "maybe")]);
    let err = resolve_crdt_flag(&options, &nodedb_types::CollectionType::document())
        .expect_err("a non-boolean crdt value must be rejected");
    assert_eq!(err.sqlstate, "42601");
}

#[test]
fn signed_deltas_require_crdt_and_authenticated_wal() {
    let no_crdt = validate_crdt_signing_storage(true, false, true)
        .expect_err("signed deltas without CRDT must be rejected");
    assert_eq!(no_crdt.sqlstate, "42601");

    let unauthenticated_wal = validate_crdt_signing_storage(true, true, false)
        .expect_err("signed deltas without authenticated WAL must be rejected");
    assert_eq!(unauthenticated_wal.sqlstate, "55000");

    validate_crdt_signing_storage(true, true, true)
        .expect("signed CRDT deltas with authenticated WAL must be accepted");
    validate_crdt_signing_storage(false, false, false)
        .expect("ordinary collections do not require WAL encryption");
}

#[test]
fn balanced_on_crdt_collection_rejected_with_0a000() {
    let err = super::validate_balanced_storage(true, true)
        .expect_err("BALANCED ON with crdt=true must be rejected");
    assert_eq!(err.sqlstate, "0A000");

    super::validate_balanced_storage(false, true)
        .expect("BALANCED ON without crdt must be accepted");
    super::validate_balanced_storage(true, false)
        .expect("crdt=true without BALANCED ON must be accepted");
}

#[test]
fn crdt_absent_defaults_false() {
    let options = opts(&[("engine", "kv")]);
    let flag = resolve_crdt_flag(&options, &nodedb_types::CollectionType::document())
        .expect("absent crdt option must resolve to a default");
    assert!(!flag);
}

/// Collection name validation: allowed chars are `[a-zA-Z0-9_-]`.
fn validate_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

#[test]
fn valid_collection_names() {
    assert!(validate_name("docs"));
    assert!(validate_name("my_collection"));
    assert!(validate_name("my-collection"));
    assert!(validate_name("Collection123"));
    assert!(validate_name("a"));
}

#[test]
fn invalid_collection_names_rejected() {
    // Semicolons are sent by psql in multi-statement queries —
    // must be rejected with a clear error, not stored silently.
    assert!(!validate_name("docs;"));
    assert!(!validate_name("bad;name"));
    assert!(!validate_name("bad name"));
    assert!(!validate_name("bad.name"));
    assert!(!validate_name("bad/name"));
    assert!(!validate_name(""));
    assert!(!validate_name("events;"));
    assert!(!validate_name("orders;"));
}

#[test]
fn dropped_collection_replace_requires_owner_or_admin() {
    use std::sync::Arc;

    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::catalog::StoredCollection;
    use crate::control::security::identity::{
        AuthMethod, AuthenticatedIdentity, DatabaseSet, Role,
    };
    use crate::control::state::SharedState;
    use crate::types::{DatabaseId, TenantId};
    use crate::wal::WalManager;

    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("dropped-replace.wal")).expect("wal"),
    );
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");

    let tenant = TenantId::new(1);
    let mut existing = StoredCollection::new(1, "dropped_docs", "alice");
    existing.is_active = false;
    let db_set = DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]);

    let owner = AuthenticatedIdentity::new_regular(
        10,
        "alice",
        tenant,
        AuthMethod::Trust,
        vec![Role::ReadWrite],
        None,
        db_set.clone(),
    );
    let stranger = AuthenticatedIdentity::new_regular(
        11,
        "bob",
        tenant,
        AuthMethod::Trust,
        vec![Role::ReadWrite],
        None,
        db_set.clone(),
    );
    let admin = AuthenticatedIdentity::new_regular(
        12,
        "ta",
        tenant,
        AuthMethod::Trust,
        vec![Role::TenantAdmin],
        None,
        db_set,
    );

    assert!(
        super::authorize_dropped_collection_replace(
            &state,
            &owner,
            DatabaseId::DEFAULT,
            &existing,
            "collection",
        )
        .is_ok()
    );
    let err = super::authorize_dropped_collection_replace(
        &state,
        &stranger,
        DatabaseId::DEFAULT,
        &existing,
        "collection",
    )
    .expect_err("non-owner must be refused before purge");
    assert_eq!(err.sqlstate, "42501");
    assert!(
        super::authorize_dropped_collection_replace(
            &state,
            &admin,
            DatabaseId::DEFAULT,
            &existing,
            "collection",
        )
        .is_ok()
    );
}
