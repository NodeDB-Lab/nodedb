// SPDX-License-Identifier: BUSL-1.1

//! Column redaction inputs for the Redis-wire surface.
//!
//! RESP commands never reach the named-projection shaping core: each handler
//! decodes its own Data-Plane payload and writes the answer straight to the
//! socket. Every command that hands back a stored field value therefore
//! applies the shared masking hook itself, on the inputs resolved here.
//!
//! A redaction policy is keyed on `(tenant, collection, role)`. RESP supplies
//! all three: the tenant and roles come from the session's authenticated
//! identity, and the collection is the one the session selected — the same
//! collection every dispatch in this module targets.

use nodedb_types::{CollectionType, DatabaseId, QualifiedCollection};

use crate::control::security::request_scope::RequestAuthScope;
use crate::control::server::response_shape::redaction::QueryRedaction;
use crate::control::state::SharedState;

use super::session::RespSession;

const DEFAULT_KV_KEY_COLUMN: &str = "key";

/// Resolve the primary-key column name of `session.collection`.
///
/// Unregistered collections (such as the implicit `"default"` RESP collection)
/// and collections without a declared primary key resolve to `"key"`.
pub(super) fn resp_kv_primary_key_column(
    state: &SharedState,
    session: &RespSession,
) -> crate::Result<String> {
    let bare = QualifiedCollection::bare_of_stored(&session.collection);
    let stored = state.credentials.catalog().get_collection(
        DatabaseId::DEFAULT,
        session.tenant_id.as_u64(),
        bare,
    )?;
    let pk = stored.as_ref().and_then(|coll| {
        let schema_pk = match &coll.collection_type {
            CollectionType::KeyValue(config) => config
                .schema
                .columns
                .iter()
                .find(|c| c.primary_key)
                .map(|c| c.name.as_str()),
            _ => None,
        };
        schema_pk.or_else(|| coll.single_declared_key())
    });
    Ok(pk.unwrap_or(DEFAULT_KV_KEY_COLUMN).to_string())
}

/// True when the session's redaction context covers either `"key"` or the
/// collection's declared primary-key column `pk_col`.
pub(super) fn resp_kv_key_is_redacted(
    state: &SharedState,
    redaction: Option<&QueryRedaction>,
    pk_col: &str,
) -> bool {
    redaction.is_some_and(|resolved| {
        resolved.field_has_rule(&state.redaction, DEFAULT_KV_KEY_COLUMN)
            || (pk_col != DEFAULT_KV_KEY_COLUMN
                && resolved.field_has_rule(&state.redaction, pk_col))
    })
}

/// Resolve this command's redaction inputs, once.
///
/// `None` only when the session has not authenticated. That is not a hole:
/// `gateway_dispatch::authorize_resp_task` — the single seam every RESP
/// command reaches the Data Plane through — refuses a session with no identity
/// before any row is read, so a `None` here can never accompany a delivered
/// row. Every authenticated command resolves a real context.
///
/// `DatabaseId::DEFAULT` matches the database RESP pins every dispatch to (the
/// protocol carries no database selector), so the policy snapshot is resolved
/// in the same database the rows are read from.
pub(super) fn resp_redaction(
    state: &SharedState,
    session: &RespSession,
) -> crate::Result<Option<QueryRedaction>> {
    let Some(identity) = session.identity.as_ref() else {
        return Ok(None);
    };
    let scope = RequestAuthScope::for_database(identity, state.auth_stores(), DatabaseId::DEFAULT)?;
    Ok(Some(QueryRedaction::for_collections(
        session.tenant_id,
        scope.auth(),
        vec![(String::new(), session.collection.clone())],
    )))
}

#[cfg(test)]
mod tests {
    use crate::control::security::identity::{
        AuthMethod, AuthenticatedIdentity, DatabaseSet, Role,
    };
    use crate::control::security::redaction::{
        RedactionMode, RedactionPolicy, RedactionRule, RedactionStore,
    };
    use crate::types::TenantId;

    use super::*;

    /// A policy is keyed on the role NAME the resolved `AuthContext` carries,
    /// which for a DB identity is its built-in role rendered as a string —
    /// `Role::ReadWrite` is `"readwrite"`.
    const RESP_ROLE: &str = "readwrite";

    fn resp_identity() -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_regular(
            7,
            "resp-user",
            TenantId::new(1),
            AuthMethod::Trust,
            vec![Role::ReadWrite],
            None,
            DatabaseSet::All,
        )
    }

    fn store_with_mask(collection: &str, role: &str, field: &str) -> RedactionStore {
        let store = RedactionStore::new();
        store.create_policy(RedactionPolicy {
            name: format!("{collection}_{role}_{field}"),
            tenant_id: 1,
            collection: collection.into(),
            display_collection: collection.into(),
            for_role: role.into(),
            rules: vec![RedactionRule {
                field: field.into(),
                mode: RedactionMode::Mask("***".into()),
            }],
        });
        store
    }

    /// An unauthenticated session resolves no context — and cannot deliver a
    /// row either, because dispatch refuses it first.
    #[test]
    fn unauthenticated_session_resolves_no_redaction() {
        use crate::bridge::dispatch::Dispatcher;
        use crate::wal::WalManager;

        let dir = tempfile::tempdir().expect("create test directory");
        let wal = std::sync::Arc::new(
            WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
        );
        let (dispatcher, _sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("construct shared state");

        assert!(
            resp_redaction(&state, &RespSession::default())
                .expect("resolve redaction")
                .is_none()
        );
    }

    /// An authenticated session resolves a context keyed on the SELECTed
    /// collection and the identity's own roles.
    #[test]
    fn authenticated_session_resolves_the_selected_collection() {
        use crate::bridge::dispatch::Dispatcher;
        use crate::wal::WalManager;

        let dir = tempfile::tempdir().expect("create test directory");
        let wal = std::sync::Arc::new(
            WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
        );
        let (dispatcher, _sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("construct shared state");

        let session = RespSession {
            collection: "users".into(),
            identity: Some(resp_identity()),
            ..RespSession::default()
        };
        let redaction = resp_redaction(&state, &session)
            .expect("resolve redaction")
            .expect("authenticated session");

        let store = store_with_mask("users", RESP_ROLE, "email");
        assert!(redaction.field_has_rule(&store, "email"));
        assert!(!redaction.field_has_rule(&store, "name"));
        // Keyed on the SELECTed collection, not on any other the tenant holds.
        assert!(!redaction.field_has_rule(&store_with_mask("orders", RESP_ROLE, "email"), "email"));
    }

    #[test]
    fn resolves_declared_kv_primary_key_and_falls_back_to_key() {
        use crate::bridge::dispatch::Dispatcher;
        use crate::control::security::catalog::StoredCollection;
        use crate::wal::WalManager;
        use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

        let dir = tempfile::tempdir().expect("create test directory");
        let wal = std::sync::Arc::new(
            WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
        );
        let (dispatcher, _sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("construct shared state");

        let schema = StrictSchema::new(vec![
            ColumnDef::required("email", ColumnType::String).with_primary_key(),
            ColumnDef::nullable("note", ColumnType::String),
        ])
        .expect("valid kv schema");
        let mut coll = StoredCollection::stamped_for_test(1, "accounts", "owner");
        coll.collection_type = CollectionType::kv(schema);
        coll.declared_primary_key = vec!["email".to_string()];
        state
            .credentials
            .catalog()
            .put_collection(DatabaseId::DEFAULT, &coll)
            .expect("store collection");

        let declared_session = RespSession {
            collection: "accounts".into(),
            identity: Some(resp_identity()),
            ..RespSession::default()
        };
        assert_eq!(
            resp_kv_primary_key_column(&state, &declared_session).expect("resolve pk"),
            "email"
        );

        let default_session = RespSession {
            collection: "default".into(),
            identity: Some(resp_identity()),
            ..RespSession::default()
        };
        assert_eq!(
            resp_kv_primary_key_column(&state, &default_session).expect("fallback pk"),
            "key"
        );
    }

    #[test]
    fn key_is_redacted_matches_both_declared_pk_and_literal_key() {
        use crate::bridge::dispatch::Dispatcher;
        use crate::wal::WalManager;

        let dir = tempfile::tempdir().expect("create test directory");
        let wal = std::sync::Arc::new(
            WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
        );
        let (dispatcher, _sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("construct shared state");

        let session = RespSession {
            collection: "accounts".into(),
            identity: Some(resp_identity()),
            ..RespSession::default()
        };
        let redaction = resp_redaction(&state, &session)
            .expect("resolve redaction")
            .expect("authenticated session");

        // No rule: not redacted.
        assert!(!resp_kv_key_is_redacted(&state, Some(&redaction), "email"));

        // Non-key rule: key is not redacted.
        state.redaction.create_policy(RedactionPolicy {
            name: "p1".into(),
            tenant_id: 1,
            collection: "accounts".into(),
            display_collection: "accounts".into(),
            for_role: RESP_ROLE.into(),
            rules: vec![RedactionRule {
                field: "note".into(),
                mode: RedactionMode::Mask("***".into()),
            }],
        });
        assert!(!resp_kv_key_is_redacted(&state, Some(&redaction), "email"));

        // Rule on declared PK marks key redacted.
        state.redaction.create_policy(RedactionPolicy {
            name: "p2".into(),
            tenant_id: 1,
            collection: "accounts".into(),
            display_collection: "accounts".into(),
            for_role: RESP_ROLE.into(),
            rules: vec![RedactionRule {
                field: "email".into(),
                mode: RedactionMode::Mask("***".into()),
            }],
        });
        assert!(resp_kv_key_is_redacted(&state, Some(&redaction), "email"));

        // Rule on literal "key" also marks declared-PK collection's key redacted.
        state.redaction.create_policy(RedactionPolicy {
            name: "p3".into(),
            tenant_id: 1,
            collection: "accounts".into(),
            display_collection: "accounts".into(),
            for_role: RESP_ROLE.into(),
            rules: vec![RedactionRule {
                field: "key".into(),
                mode: RedactionMode::Mask("***".into()),
            }],
        });
        assert!(resp_kv_key_is_redacted(&state, Some(&redaction), "email"));
    }
}
