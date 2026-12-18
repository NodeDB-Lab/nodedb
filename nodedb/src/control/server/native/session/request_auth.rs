// SPDX-License-Identifier: BUSL-1.1

//! Per-frame `FID_REQUEST_AUTH = 99` verification and scoping helpers for
//! [`super::NativeSession`].

use nodedb_types::protocol::NativeResponse;

use super::dispatch;
use crate::control::security::auth_context::generate_session_id;
use crate::control::security::identity::{AuthenticatedIdentity, DatabaseSet};
use crate::control::security::jwks::registry::VerifiedJwtClaims;
use crate::control::security::jwt::JwtClaims;
use crate::control::server::native::sqlstate_code::sqlstate_error;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

const MAX_REQUEST_AUTH_BYTES: usize = 4096;
const MAX_REQUEST_AUTH_ARRAY_LEN: usize = 16;

/// Verify a per-frame `FID_REQUEST_AUTH = 99` JWT assertion and build an
/// ephemeral `(AuthenticatedIdentity, VerifiedJwtClaims, session_id)` tuple
/// scoped to `current_database` without mutating the connection's base session.
pub(super) async fn resolve_frame_request_auth(
    state: &SharedState,
    session_identity: &AuthenticatedIdentity,
    current_database: DatabaseId,
    seq: u64,
    token: &str,
) -> Result<(AuthenticatedIdentity, VerifiedJwtClaims, String), Box<NativeResponse>> {
    if token.is_empty() || token.len() > MAX_REQUEST_AUTH_BYTES {
        return Err(Box::new(sqlstate_error(
            seq,
            "28000",
            "request_auth assertion must be 1..=4096 bytes",
        )));
    }
    let Some(jwks) = state.jwks_registry.as_deref() else {
        return Err(Box::new(sqlstate_error(
            seq,
            "28000",
            "request_auth rejected: JWKS verifier is not configured",
        )));
    };
    let (mut identity, verified) = jwks.validate_with_claims(token).await.map_err(|err| {
        Box::new(sqlstate_error(
            seq,
            "28000",
            format!("invalid request_auth assertion: {err}"),
        ))
    })?;
    if let Err(msg) = validate_request_auth_array_bounds(verified.claims()) {
        return Err(Box::new(sqlstate_error(seq, "28000", msg)));
    }
    crate::control::security::jwt_policy::enforce_stateful_jwt_policy(
        state,
        verified.claims(),
        &identity,
    )
    .map_err(|err| Box::new(dispatch::error_to_native(seq, &err)))?;

    if identity.tenant_id != session_identity.tenant_id {
        return Err(Box::new(sqlstate_error(
            seq,
            "28000",
            "request_auth assertion tenant does not match session tenant",
        )));
    }

    apply_request_auth_database_scope(
        &mut identity,
        verified.claims(),
        session_identity,
        current_database,
        seq,
    )?;

    let session_id = match verified.claims().sid.as_deref() {
        Some(sid) if !sid.is_empty() => sid.to_owned(),
        _ => generate_session_id().map_err(|err| Box::new(dispatch::error_to_native(seq, &err)))?,
    };
    Ok((identity, verified, session_id))
}

fn apply_request_auth_database_scope(
    identity: &mut AuthenticatedIdentity,
    claims: &JwtClaims,
    session_identity: &AuthenticatedIdentity,
    current_database: DatabaseId,
    seq: u64,
) -> Result<(), Box<NativeResponse>> {
    if !session_identity.can_access_database(current_database) {
        return Err(Box::new(sqlstate_error(
            seq,
            "42501",
            "permission denied for database",
        )));
    }

    // Explicit `"databases"` / `"accessible_databases"` claim overrides the
    // static provider's default `[DEFAULT]` placeholder: empty means wildcard,
    // non-empty restricts the assertion strictly to the listed database IDs.
    let explicit_claim = claims
        .extra
        .get("databases")
        .or_else(|| claims.extra.get("accessible_databases"));
    if let Some(claim_val) = explicit_claim {
        let Some(arr) = claim_val.as_array() else {
            return Err(Box::new(sqlstate_error(
                seq,
                "42501",
                "permission denied for database",
            )));
        };
        if arr.is_empty() {
            identity.accessible_databases =
                DatabaseSet::Some(smallvec::smallvec![current_database]);
            return Ok(());
        }
        let mut parsed = smallvec::SmallVec::<[DatabaseId; 4]>::new();
        for item in arr {
            let Some(db_id) = item.as_u64() else {
                return Err(Box::new(sqlstate_error(
                    seq,
                    "42501",
                    "permission denied for database",
                )));
            };
            let db = DatabaseId::new(db_id);
            if !parsed.contains(&db) {
                parsed.push(db);
            }
        }
        identity.accessible_databases = DatabaseSet::Some(parsed);
        if !identity.can_access_database(current_database) {
            return Err(Box::new(sqlstate_error(
                seq,
                "42501",
                "permission denied for database",
            )));
        }
        return Ok(());
    }

    // Without an explicit claim, only grant `current_database` when the
    // assertion has no explicit database restriction (`default_database` is
    // `None` and `accessible_databases` is either empty or the static
    // provider's placeholder `[DatabaseId::DEFAULT]`).
    match &mut identity.accessible_databases {
        DatabaseSet::All => Ok(()),
        DatabaseSet::Some(dbs) => {
            if dbs.contains(&current_database) {
                return Ok(());
            }
            let is_wildcard_default = identity.default_database.is_none()
                && (dbs.is_empty() || dbs.as_slice() == [DatabaseId::DEFAULT]);
            if is_wildcard_default {
                dbs.push(current_database);
                Ok(())
            } else {
                Err(Box::new(sqlstate_error(
                    seq,
                    "42501",
                    "permission denied for database",
                )))
            }
        }
    }
}

fn validate_request_auth_array_bounds(claims: &JwtClaims) -> Result<(), &'static str> {
    if claims.roles.len() > MAX_REQUEST_AUTH_ARRAY_LEN
        || claims.aud.len() > MAX_REQUEST_AUTH_ARRAY_LEN
    {
        return Err("request_auth array claim exceeds maximum of 16 items");
    }
    if let Some(scope_str) = claims.extra.get("scope").and_then(|v| v.as_str())
        && scope_str.split_whitespace().count() > MAX_REQUEST_AUTH_ARRAY_LEN
    {
        return Err("request_auth scope claim exceeds maximum of 16 items");
    }
    for value in claims.extra.values() {
        if json_value_exceeds_array_cap(value, MAX_REQUEST_AUTH_ARRAY_LEN) {
            return Err("request_auth array claim exceeds maximum of 16 items");
        }
    }
    Ok(())
}

fn json_value_exceeds_array_cap(value: &serde_json::Value, max_len: usize) -> bool {
    match value {
        serde_json::Value::Array(items) => {
            items.len() > max_len
                || items
                    .iter()
                    .any(|item| json_value_exceeds_array_cap(item, max_len))
        }
        serde_json::Value::Object(map) => map
            .values()
            .any(|v| json_value_exceeds_array_cap(v, max_len)),
        _ => false,
    }
}
