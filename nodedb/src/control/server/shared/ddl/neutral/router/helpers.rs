// SPDX-License-Identifier: BUSL-1.1

//! Shared helpers for the DDL router clusters.

use nodedb_sql::parser::preprocess::lex::find_ascii_case_insensitive;

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

/// Existence check backing the `CreateCollection` / `CreateTable`
/// `if_not_exists: true` short-circuit. Only an active collection matches;
/// soft-dropped collections are eligible to be recreated, and catalog read
/// errors propagate instead of being swallowed.
pub(super) fn collection_exists(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    name: &str,
    database_id: DatabaseId,
) -> Result<bool, DdlError> {
    let catalog = state.credentials.catalog();
    let tid = identity.tenant_id.as_u64();
    catalog
        .get_collection(database_id, tid, name)
        .map(|opt| opt.is_some_and(|c| c.is_active))
        .map_err(|e| DdlError::from_error(&e))
}

/// Extract the single-quoted collection argument from `SELECT LAST_VALUES('coll')`.
pub(super) fn extract_last_values_arg(sql: &str) -> Option<String> {
    let prefix = "LAST_VALUES(";
    let pos = find_ascii_case_insensitive(sql, prefix)?;
    let after = &sql[pos + prefix.len()..];
    let start = after.find('\'')?;
    let end = after[start + 1..].find('\'')?;
    Some(after[start + 1..start + 1 + end].to_string())
}

/// Extract `('collection', series_id)` from a `SELECT LAST_VALUE(...)` call.
pub(super) fn extract_last_value_args(sql: &str) -> Option<(String, u64)> {
    let pos = find_ascii_case_insensitive(sql, "LAST_VALUE(")?;
    let after = &sql[pos + 11..];
    let close = after.find(')')?;
    let inner = &after[..close];
    let parts: Vec<&str> = inner.splitn(2, ',').collect();
    if parts.len() != 2 {
        return None;
    }
    let collection = parts[0].trim().trim_matches('\'').to_string();
    let series_id: u64 = parts[1].trim().parse().ok()?;
    Some((collection, series_id))
}
