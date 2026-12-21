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
#[path = "redaction_tests.rs"]
mod tests;
