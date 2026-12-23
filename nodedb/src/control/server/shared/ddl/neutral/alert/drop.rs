// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `DROP ALERT` DDL handler.
//!
//! The removal is replicated: a `DeleteAlertRule` entry drops the row, the
//! registry entry, and the hysteresis state on every node. The `_alert_rules`
//! CRDT-sync tombstone is edge-to-cloud sync, so it stays in the handler.
//!
//! Syntax: `DROP ALERT [IF EXISTS] <name>`

use nodedb_types::DatabaseId;

use crate::control::catalog_entry::incarnation::RowKey;
use crate::control::catalog_overlay::exists_in_block;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::{require_tenant_admin, status};

/// CRDT collection name for alert rule sync between Origin and Lite.
const ALERT_RULES_CRDT_COLLECTION: &str =
    crate::event::crdt_sync::types::DefinitionFamily::AlertRules.collection();

fn err(sqlstate: &str, message: String) -> DdlError {
    DdlError::new(sqlstate, message)
}

/// `DROP ALERT [IF EXISTS] <name>`. `name` is the parsed alert name.
///
/// The tenant-admin gate runs first, so the answer for a missing alert is the
/// same refusal an existing one gets for a caller who may not drop alerts.
pub async fn drop_alert(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    name: &str,
    if_exists: bool,
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "drop alerts")?;

    let tenant_id = identity.tenant_id.as_u64();

    if !exists_in_block(
        &RowKey::AlertRule(database_id.as_u64(), tenant_id, name),
        state
            .alert_registry
            .get(database_id.as_u64(), tenant_id, name)
            .is_some(),
    ) {
        if if_exists {
            return Ok(status("DROP ALERT"));
        }
        return Err(err("42704", format!("alert '{name}' does not exist")));
    }

    super::replicate::propose_delete(state, database_id.as_u64(), tenant_id, name).await?;

    // Removal notice for the tenant admins' Lite sessions. Handler-scoped:
    // the apply path runs on every node, so emitting there duplicates it.
    super::super::system_notice::SystemNotice {
        state,
        database_id,
        tenant_id,
        collection: ALERT_RULES_CRDT_COLLECTION,
        document_id: name.to_string(),
    }
    .delete();

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("DROP ALERT {name}"),
    );

    tracing::info!(name, "alert rule dropped");

    Ok(status("DROP ALERT"))
}
