// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `DROP MATERIALIZED VIEW [IF EXISTS]` handler.
//!
//! Authorization via [`super::super::object_permission::require_drop_materialized_view`]
//! runs unconditionally before reading `mv_registry` or catalog state so `IF EXISTS`
//! never leaks existence or bypasses policy checks.

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::result::{DdlError, DdlResult};

fn err(sqlstate: &str, message: String) -> DdlError {
    DdlError::new(sqlstate, message)
}

pub async fn drop_materialized_view(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    name: &str,
    if_exists: bool,
) -> Result<Vec<DdlResult>, DdlError> {
    super::super::object_permission::require_drop_materialized_view(
        state,
        identity,
        database_id,
        name,
        "drop materialized views",
    )?;

    let tenant_id = identity.tenant_id;

    // Streaming MVs live in the Event-Plane registry (`mv_registry`), not the
    // periodic MV catalog. Handle them first: delete the catalog record and
    // unregister from the live registry. Falls through to the periodic path
    // below when no streaming MV of this name exists, preserving IF EXISTS.
    if state
        .mv_registry
        .get_def(database_id, tenant_id.as_u64(), name)
        .is_some()
    {
        let entry = crate::control::catalog_entry::CatalogEntry::DeleteStreamingMaterializedView {
            database_id: database_id.as_u64(),
            tenant_id: tenant_id.as_u64(),
            name: name.to_string(),
        };
        crate::control::metadata_proposer::propose_catalog_entry_async(state, &entry)
            .await
            .map_err(|error| DdlError::from_error_in_context("metadata propose", &error))?;
        tracing::info!(view = name, "streaming materialized view dropped");
        return Ok(vec![DdlResult::Status {
            command: "DROP MATERIALIZED VIEW".to_string(),
            rows_affected: None,
        }]);
    }

    // Pre-check existence so `IF EXISTS` + missing is a no-op
    // that never touches raft.
    let exists_before = state
        .credentials
        .catalog()
        .get_materialized_view(database_id.as_u64(), tenant_id.as_u64(), name)
        .map_err(|error| DdlError::from_error(&error))?
        .is_some();
    if !exists_before && !if_exists {
        return Err(err(
            "42P01",
            format!("materialized view '{name}' does not exist"),
        ));
    }
    if !exists_before {
        return Ok(vec![DdlResult::Status {
            command: "DROP MATERIALIZED VIEW".to_string(),
            rows_affected: None,
        }]);
    }

    let entry = crate::control::catalog_entry::CatalogEntry::DeleteMaterializedView {
        database_id: database_id.as_u64(),
        tenant_id: tenant_id.as_u64(),
        name: name.to_string(),
        // Frozen by the proposer's stamp.
        target_descriptor_version: 0,
        target_hlc: nodedb_types::Hlc::ZERO,
    };
    // The apply deletes the definition and its target, and reclaims the
    // target's storage in post-apply on every node, this one included.
    crate::control::metadata_proposer::propose_catalog_entry_async(state, &entry)
        .await
        .map_err(|error| DdlError::from_error_in_context("metadata propose", &error))?;

    tracing::info!(view = name, "materialized view dropped");

    Ok(vec![DdlResult::Status {
        command: "DROP MATERIALIZED VIEW".to_string(),
        rows_affected: None,
    }])
}
