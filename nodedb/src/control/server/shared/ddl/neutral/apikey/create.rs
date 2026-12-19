// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `CREATE API KEY` handler.
//!
//! The permission checks, owner-subset validation, key preparation, catalog
//! propose / single-node fallback, `install_replicated_key`, and `audit_record`
//! side effects run here. The result is the protocol-neutral
//! [`DdlResult`] over [`ShapedRows`].

use crate::control::server::response_shape::types::ColumnSpec;
use crate::control::server::response_shape::types::DdlColType;
use serde_json::{Map, Value as JsonValue};

use crate::control::security::audit::AuditEvent;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::{
    is_own_account, require_superuser_for_target, require_tenant_admin,
};
use super::parse::{
    build_owner_database_set_for_user, err, parse_key_scopes, parse_with_databases,
};

/// Columns of `create_api_key`.
pub(crate) const CREATE_API_KEY_COLUMNS: &[ColumnSpec] =
    &[ColumnSpec::new("api_key", DdlColType::Text)];

/// The `EXPIRES <seconds>` clause of a `CREATE API KEY`. No clause is a key
/// that never expires, and is `0`. A zero, a missing value, or an unreadable
/// value is refused: `EXPIRES 0` must not read as "never".
fn parse_expires_secs(parts: &[&str]) -> Result<u64, DdlError> {
    let Some(at) = parts.iter().position(|p| p.eq_ignore_ascii_case("EXPIRES")) else {
        return Ok(0);
    };
    parts
        .get(at + 1)
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|secs| *secs > 0)
        .ok_or_else(|| {
            err(
                "42601",
                "EXPIRES must be a positive number of seconds; omit EXPIRES for a key that never expires",
            )
        })
}

/// CREATE API KEY FOR <user> [EXPIRES <seconds>] [WITH SCOPES ...] [WITH DATABASES (db1, db2)]
///
/// Returns the full API key (shown once). Requires admin or self.
pub async fn create_api_key(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if parts.len() < 5 {
        return Err(err(
            "42601",
            "syntax: CREATE API KEY FOR <user> [EXPIRES <seconds>] [WITH DATABASES (db1, db2)]",
        ));
    }

    if !parts[1].eq_ignore_ascii_case("API")
        || !parts[2].eq_ignore_ascii_case("KEY")
        || !parts[3].eq_ignore_ascii_case("FOR")
    {
        return Err(err(
            "42601",
            "syntax: CREATE API KEY FOR <user> [EXPIRES <seconds>] [WITH DATABASES (db1, db2)]",
        ));
    }

    let target_username = parts[4];

    // Look up the target user as this statement sees it: a user created
    // earlier in the transaction counts, one dropped in it does not.
    // Users can create keys for their own local account; admin is required for
    // other users, and only superusers can manage keys for superuser targets.
    let target_opt = super::super::role_checks::visible_user_in(state, identity, target_username);
    let is_own = target_opt
        .as_ref()
        .is_some_and(|u| is_own_account(identity, u.user_id, &u.username));
    if !is_own {
        require_tenant_admin(identity, "create API keys for other users")?;
    }
    let target_user =
        target_opt.ok_or_else(|| err("42704", format!("user '{target_username}' not found")))?;
    require_superuser_for_target(identity, &target_user, "create API keys for")?;

    // Parse optional EXPIRES. Omit it for a key that never expires.
    let expires_secs = parse_expires_secs(parts)?;

    // Parse optional WITH SCOPES.
    let key_scopes = parse_key_scopes(parts, state)?;

    // Parse optional WITH DATABASES (db1, db2, ...).
    let requested_db_ids = parse_with_databases(parts, state)?;

    // Build owner_set for subset validation at CREATE time.
    let owner_set = build_owner_database_set_for_user(state, &target_user)?;

    // Validate: requested set must be ⊆ owner_set.
    let accessible_databases = match requested_db_ids {
        None => {
            // No WITH DATABASES clause: inherit owner at bind time.
            vec![]
        }
        Some(ids) => {
            for &db_id in &ids {
                if !owner_set.contains(db_id) {
                    let db_name = state
                        .credentials
                        .catalog()
                        .get_database_name_by_id(db_id)
                        .ok()
                        .flatten()
                        .unwrap_or_else(|| format!("<id:{}>", db_id.as_u64()));
                    return Err(err(
                        "42501",
                        format!(
                            "permission denied: API key cannot have wider access than owner; \
                             database '{db_name}' not in owner's set"
                        ),
                    ));
                }
            }
            ids
        }
    };

    // Build the `StoredApiKey` on the proposer — generates key_id +
    // secret + SHA-256 hash. Only the returned `token` contains the
    // plaintext secret (shown once to the client). The hashed record
    // replicates through raft; every node's applier writes redb +
    // installs the record into the in-memory cache.
    let (stored, token) =
        state
            .api_keys
            .prepare_key(crate::control::security::apikey::CreateKeyParams {
                username: target_username,
                user_id: target_user.user_id,
                tenant_id: crate::types::TenantId::new(target_user.tenant_id),
                expires_secs,
                scope: key_scopes,
                accessible_databases,
            })?;
    let entry = crate::control::catalog_entry::CatalogEntry::PutApiKey(Box::new(stored.clone()));
    crate::control::metadata_proposer::propose_catalog_entry_async(state, &entry)
        .await
        .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;

    state.audit_record(
        AuditEvent::PrivilegeChange,
        Some(identity.tenant_id),
        &identity.username,
        &format!("created API key for user '{target_username}'"),
    );

    // Return the token as a query result (shown once).
    let mut row = Map::new();
    row.insert("api_key".to_string(), JsonValue::String(token));

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(
        ColumnSpec::names(CREATE_API_KEY_COLUMNS),
        vec![row],
    ))])
}

#[cfg(test)]
mod tests {
    use super::parse_expires_secs;

    fn parts(sql: &str) -> Vec<&str> {
        sql.split_whitespace().collect()
    }

    #[test]
    fn no_expires_clause_is_a_key_that_never_expires() {
        assert_eq!(
            parse_expires_secs(&parts("CREATE API KEY FOR u1")).expect("no clause"),
            0
        );
    }

    #[test]
    fn a_positive_number_of_seconds_is_read() {
        let p = parts("CREATE API KEY FOR u1 EXPIRES 3600 WITH SCOPES 'read'");
        assert_eq!(parse_expires_secs(&p).expect("seconds"), 3600);
    }

    #[test]
    fn zero_a_missing_value_and_text_are_refused() {
        for sql in [
            "CREATE API KEY FOR u1 EXPIRES 0",
            "CREATE API KEY FOR u1 EXPIRES",
            "CREATE API KEY FOR u1 EXPIRES soon",
            "CREATE API KEY FOR u1 EXPIRES -5",
        ] {
            let refused = parse_expires_secs(&parts(sql)).expect_err(sql);
            assert_eq!(refused.sqlstate, "42601", "{sql}");
        }
    }
}
