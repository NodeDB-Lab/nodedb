// SPDX-License-Identifier: BUSL-1.1

//! `DROP PROCEDURE [IF EXISTS]` DDL handler.
//!
//! The catalog path (existence pre-check so `IF EXISTS` on a missing
//! procedure never touches raft, `propose_catalog_entry_async`, and the
//! `audit_record` call) runs here. The result is the protocol-neutral [`DdlResult`] / [`DdlError`].

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::sql_parse::parse_ident_token;
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::{require_tenant_admin, status};

/// Handle `DROP PROCEDURE [IF EXISTS] <name>`
pub async fn drop_procedure(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: crate::types::DatabaseId,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "drop procedures")?;

    if parts.len() < 3 {
        return Err(DdlError::new(
            "42601",
            "syntax: DROP PROCEDURE [IF EXISTS] <name>",
        ));
    }

    let mut idx = 2;
    let if_exists = if parts.len() > 4
        && parts[2].eq_ignore_ascii_case("IF")
        && parts[3].eq_ignore_ascii_case("EXISTS")
    {
        idx = 4;
        true
    } else {
        false
    };

    if idx >= parts.len() {
        return Err(DdlError::new("42601", "procedure name required"));
    }
    let name = parse_ident_token(parts[idx].trim_end_matches(';'))?;
    let tenant_id = identity.tenant_id.as_u64();

    let catalog = state.credentials.catalog();

    // Pre-check existence so `IF EXISTS` on a missing procedure is
    // a clean no-op that never touches raft.
    let exists_before = catalog
        .get_procedure_in_database(database_id, tenant_id, &name)
        .map_err(|e| DdlError::from_error_in_context("catalog read", &e))?
        .is_some();
    if !exists_before && !if_exists {
        return Err(DdlError::new(
            "42883",
            format!("procedure '{name}' does not exist"),
        ));
    }
    if !exists_before {
        return Ok(status("DROP PROCEDURE"));
    }

    let entry = crate::control::catalog_entry::CatalogEntry::DeleteProcedure {
        database_id,
        tenant_id,
        name: name.clone(),
        // Frozen by the proposer's stamp.
        target_descriptor_version: 0,
        target_hlc: nodedb_types::Hlc::ZERO,
    };
    crate::control::metadata_proposer::propose_catalog_entry_async(state, &entry)
        .await
        .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("DROP PROCEDURE {name}"),
    );

    Ok(status("DROP PROCEDURE"))
}
