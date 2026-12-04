// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `DROP RETENTION POLICY` DDL handler.
//!
//! Existence is decided on the leader, before the propose. The removal is a
//! replicated `DeleteRetentionPolicy`, so every node drops the row and its
//! registry entry.
//!
//! Syntax:
//! ```sql
//! DROP RETENTION POLICY <name> [ON <collection>]
//! ```

use nodedb_types::DatabaseId;

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::session::ddl_buffer;
use crate::control::server::shared::session::ddl_effect::DeferredDdlEffect;
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::require_tenant_admin;
use super::replicate::{apply_dropped_effects, propose_delete};

fn err(sqlstate: &str, message: String) -> DdlError {
    DdlError::new(sqlstate, message)
}

pub async fn drop_retention_policy(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    name: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "drop retention policies")?;

    let name = name.to_string();
    let tenant_id = identity.tenant_id.as_u64();

    // Verify policy exists (including uncommitted DDL) and capture definition.
    let committed = state
        .retention_policy_registry
        .get(database_id.as_u64(), tenant_id, &name);
    let policy_def = crate::control::catalog_overlay::resolve_retention_policy(
        database_id.as_u64(),
        tenant_id,
        &name,
        committed,
    )
    .ok_or_else(|| err("42704", format!("retention policy '{name}' does not exist")))?;

    // Buffered inside an explicit transaction; replicated immediately otherwise.
    propose_delete(state, &policy_def).await?;

    // Removal notice + unregister auto-created continuous aggregates wait for
    // COMMIT when inside an explicit transaction so ROLLBACK keeps them live.
    if !ddl_buffer::defer_effect(DeferredDdlEffect::RetentionPolicyDropped(
        policy_def.clone(),
    )) {
        apply_dropped_effects(state, &policy_def).await;
    }

    let collection = policy_def.collection.clone();

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("DROP RETENTION POLICY {name}"),
    );

    tracing::info!(name, %collection, "retention policy dropped");

    Ok(vec![DdlResult::Status {
        command: "DROP RETENTION POLICY".to_string(),
        rows_affected: None,
    }])
}
