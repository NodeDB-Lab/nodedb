// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `DROP CHANGE STREAM` DDL handler.
//!
//! The catalog path (`propose_catalog_entry` and the `audit_record` call) runs
//! here. Applying the entry stops the stream's delivery tasks on every node.
//! The result is the protocol-neutral [`DdlResult`] / [`DdlError`].

use crate::control::catalog_entry::incarnation::RowKey;
use crate::control::catalog_overlay::exists_in_block;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::sql_parse::parse_ident_token;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::{require_tenant_admin, status};

/// Existence check used by the neutral router's `DROP CHANGE STREAM IF EXISTS`
/// short-circuit. It checks the in-memory stream registry for the identity
/// tenant, with this block's own CREATE and DROP counted.
pub fn change_stream_exists(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    name: &str,
) -> bool {
    let tid = identity.tenant_id.as_u64();
    exists_in_block(
        &RowKey::ChangeStream(database_id.as_u64(), tid, name),
        state.stream_registry.get(database_id, tid, name).is_some(),
    )
}

/// Handle `DROP CHANGE STREAM [IF EXISTS] <name>`
pub async fn drop_change_stream(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "drop change streams")?;

    // parts: ["DROP", "CHANGE", "STREAM", ...]
    let (if_exists, name) = if parts.len() >= 6
        && parts[3].eq_ignore_ascii_case("IF")
        && parts[4].eq_ignore_ascii_case("EXISTS")
    {
        (true, parse_ident_token(parts[5])?)
    } else if parts.len() >= 4 {
        (false, parse_ident_token(parts[3])?)
    } else {
        return Err(DdlError::new(
            "42601",
            "expected DROP CHANGE STREAM [IF EXISTS] <name>",
        ));
    };

    let tenant_id = identity.tenant_id.as_u64();

    let catalog = state.credentials.catalog();

    // Pre-check existence via the catalog. This block's own CREATE and DROP
    // count.
    let committed = catalog
        .get_change_stream(database_id, tenant_id, &name)
        .map_err(|e| DdlError::from_error_in_context("read change stream", &e))?
        .is_some();
    let existed_before = exists_in_block(
        &RowKey::ChangeStream(database_id.as_u64(), tenant_id, &name),
        committed,
    );
    if !existed_before && !if_exists {
        return Err(DdlError::new(
            "42704",
            format!("change stream '{name}' does not exist"),
        ));
    }
    if !existed_before {
        return Ok(status("DROP CHANGE STREAM"));
    }

    let entry = crate::control::catalog_entry::CatalogEntry::DeleteChangeStream {
        database_id: database_id.as_u64(),
        tenant_id,
        name: name.clone(),
        target_hlc: nodedb_types::Hlc::ZERO,
    };
    crate::control::metadata_proposer::propose_catalog_entry_async(state, &entry)
        .await
        .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("DROP CHANGE STREAM {name}"),
    );

    Ok(status("DROP CHANGE STREAM"))
}
