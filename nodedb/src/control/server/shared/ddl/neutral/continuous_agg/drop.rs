// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `DROP CONTINUOUS AGGREGATE` handler.
//!
//! The catalog path (`propose_and_apply` for the `DeleteContinuousAggregate` entry),
//! the `parts[3]` name extraction, and the arity check run here;
//! the result is the protocol-neutral [`DdlResult`] / [`DdlError`]. The
//! [`continuous_aggregate_exists`] helper backs the router's IF EXISTS short-circuit guard.

use crate::control::security::identity::{AuthenticatedIdentity, Role};
use crate::control::server::shared::ddl::sql_parse::parse_ident_token;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::catalog::propose_and_apply_async;
use super::super::super::result::{DdlError, DdlResult};

fn err(sqlstate: &str, message: String) -> DdlError {
    DdlError::new(sqlstate, message)
}

/// Whether a continuous aggregate exists in the catalog for the identity
/// tenant. A catalog read error is not an absent aggregate. Used by the router's IF EXISTS short-circuit guard.
pub fn continuous_aggregate_exists(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    name: &str,
) -> Result<bool, DdlError> {
    Ok(state
        .credentials
        .catalog()
        .get_continuous_aggregate(database_id.as_u64(), identity.tenant_id.as_u64(), name)
        .map_err(|e| DdlError::from_error_in_context("catalog error", &e))?
        .is_some())
}

/// `DROP CONTINUOUS AGGREGATE <name>`.
///
/// `parts` is the whitespace-tokenised statement; positions 0..=2 are
/// `["DROP", "CONTINUOUS", "AGGREGATE"]` and position 3 is the name.
pub async fn drop_continuous_aggregate(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if parts.len() < 4 {
        return Err(err(
            "42601",
            "syntax: DROP CONTINUOUS AGGREGATE <name>".to_string(),
        ));
    }

    // A single-quoted spelling of the name is accepted, so strip that quoting
    // before the identifier decode.
    let name = parse_ident_token(
        parts
            .last()
            .ok_or_else(|| err("42601", "missing continuous aggregate name".to_string()))?
            .trim_matches('\''),
    )?;
    let tenant_id = identity.tenant_id;
    let stored = state
        .credentials
        .catalog()
        .get_continuous_aggregate(database_id.as_u64(), tenant_id.as_u64(), &name)
        .map_err(|e| DdlError::from_error_in_context("catalog read", &e))?
        .ok_or_else(|| {
            err(
                "42704",
                format!("continuous aggregate '{name}' does not exist"),
            )
        })?;
    let is_owner = stored.owner == identity.username;
    let is_admin = identity.is_superuser || identity.has_role(&Role::TenantAdmin);
    if !is_owner && !is_admin {
        return Err(err(
            "42501",
            format!("permission denied to drop continuous aggregate '{name}'"),
        ));
    }

    let entry = crate::control::catalog_entry::CatalogEntry::DeleteContinuousAggregate {
        database_id: database_id.as_u64(),
        tenant_id: tenant_id.as_u64(),
        name: name.clone(),
        // Frozen by the proposer's stamp.
        target_descriptor_version: 0,
        target_hlc: nodedb_types::Hlc::ZERO,
    };
    propose_and_apply_async(state, &entry).await?;

    tracing::info!(name, "continuous aggregate dropped");

    Ok(vec![DdlResult::Status {
        command: "DROP CONTINUOUS AGGREGATE".to_string(),
        rows_affected: None,
    }])
}
