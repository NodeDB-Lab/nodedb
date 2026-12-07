// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `DROP TRIGGER` and `ALTER TRIGGER ... ENABLE/DISABLE/OWNER`
//! DDL handlers.
//!
//! Every trigger definition mutation is committed as a `CatalogEntry`, so the
//! selected database scope, descriptor stamp, owner row, and registry state are
//! applied consistently on every node.

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::sql_parse::parse_ident_token;
use crate::control::state::SharedState;

use super::super::super::catalog::propose_and_apply_async;
use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::{require_owner_candidate, require_tenant_admin, status};
use super::create::emit_trigger_put;

/// Existence check used by the `DROP TRIGGER IF EXISTS` guard in the neutral
/// router. Returns `false` when the catalog is unavailable or the read errors.
pub fn trigger_exists(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: crate::types::DatabaseId,
    name: &str,
) -> bool {
    let catalog = state.credentials.catalog();
    let tenant_id = identity.tenant_id.as_u64();
    matches!(
        catalog.get_trigger_in_database(database_id, tenant_id, name),
        Ok(Some(_))
    )
}

/// Handle `DROP TRIGGER [IF EXISTS] <name>`
pub async fn drop_trigger(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: crate::types::DatabaseId,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "drop triggers")?;

    let (name, if_exists) = parse_drop_trigger(parts)?;
    let tenant_id = identity.tenant_id.as_u64();

    let catalog = state.credentials.catalog();

    // Check existence before proposing (so `IF EXISTS` + missing
    // trigger returns a clean success without touching raft).
    let exists_before = catalog
        .get_trigger_in_database(database_id, tenant_id, &name)
        .map_err(|e| DdlError::from_error_in_context("catalog read", &e))?
        .is_some();
    if !exists_before && !if_exists {
        return Err(DdlError::new(
            "42704",
            format!("trigger '{name}' does not exist"),
        ));
    }
    if !exists_before {
        return Ok(status("DROP TRIGGER"));
    }

    let entry = crate::control::catalog_entry::CatalogEntry::DeleteTrigger {
        database_id,
        tenant_id,
        name: name.clone(),
        // Frozen by the proposer's stamp.
        target_descriptor_version: 0,
        target_hlc: nodedb_types::Hlc::ZERO,
    };
    propose_and_apply_async(state, &entry).await?;

    // Broadcast deletion to connected Lite sessions.
    {
        use nodedb_types::sync::wire::DefinitionSyncMsg;
        let msg = DefinitionSyncMsg {
            tenant_id,
            database_id: database_id.as_u64(),
            definition_type: "trigger".into(),
            name: name.clone(),
            action: "delete".into(),
            payload: vec![],
        };
        state.definition_sync_fanout.broadcast(&msg);
    }

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("DROP TRIGGER {name}"),
    );

    Ok(status("DROP TRIGGER"))
}

/// Handle `ALTER TRIGGER <name> ENABLE|DISABLE|OWNER TO <new_owner>`.
///
/// `name` and `action` come from the typed `AutomationStmt::AlterTrigger`
/// variant. `new_owner` is `Some` when `action == "OWNER"`.
pub async fn alter_trigger(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: crate::types::DatabaseId,
    name: &str,
    action: &str,
    new_owner: Option<&str>,
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "alter triggers")?;

    if action == "OWNER" {
        return alter_trigger_owner(state, identity, database_id, name, new_owner).await;
    }

    let enabled = match action {
        "ENABLE" => true,
        "DISABLE" => false,
        _ => {
            return Err(DdlError::new(
                "42601",
                format!("expected ENABLE, DISABLE, or OWNER TO, got '{action}'"),
            ));
        }
    };

    let tenant_id = identity.tenant_id.as_u64();
    let catalog = state.credentials.catalog();

    let mut trigger = catalog
        .get_trigger_in_database(database_id, tenant_id, name)
        .map_err(|e| DdlError::from_error(&e))?
        .ok_or_else(|| DdlError::new("42704", format!("trigger '{name}' does not exist")))?;

    trigger.enabled = enabled;
    let entry = crate::control::catalog_entry::CatalogEntry::PutTrigger(Box::new(trigger.clone()));
    propose_and_apply_async(state, &entry).await?;
    emit_trigger_put(state, &trigger);

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("ALTER TRIGGER {name} {action}"),
    );

    Ok(status("ALTER TRIGGER"))
}

/// Handle `ALTER TRIGGER <name> OWNER TO <new_owner>`
async fn alter_trigger_owner(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: crate::types::DatabaseId,
    name: &str,
    new_owner: Option<&str>,
) -> Result<Vec<DdlResult>, DdlError> {
    let new_owner = new_owner
        .ok_or_else(|| DdlError::new("42601", "syntax: ALTER TRIGGER <name> OWNER TO <new_owner>"))?
        .trim_end_matches(';')
        .to_string();

    let tenant_id = identity.tenant_id.as_u64();
    let catalog = state.credentials.catalog();

    let mut trigger = catalog
        .get_trigger_in_database(database_id, tenant_id, name)
        .map_err(|e| DdlError::from_error(&e))?
        .ok_or_else(|| DdlError::new("42704", format!("trigger '{name}' does not exist")))?;

    // Do not mutate a definition until the target principal is valid for the
    // caller's tenant. The tenant-admin gate in `alter_trigger` authorizes the
    // transfer.
    require_owner_candidate(state, identity, &new_owner)?;

    let old_owner = trigger.owner.clone();
    trigger.owner = new_owner.clone();
    let entry = crate::control::catalog_entry::CatalogEntry::PutTrigger(Box::new(trigger.clone()));
    propose_and_apply_async(state, &entry).await?;
    emit_trigger_put(state, &trigger);

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("ALTER TRIGGER {name} OWNER TO {new_owner} (was: {old_owner})"),
    );

    Ok(status("ALTER TRIGGER"))
}

fn parse_drop_trigger(parts: &[&str]) -> Result<(String, bool), DdlError> {
    if parts.len() < 3 {
        return Err(DdlError::new(
            "42601",
            "syntax: DROP TRIGGER [IF EXISTS] <name>",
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
        return Err(DdlError::new("42601", "trigger name required"));
    }
    let name = parse_ident_token(parts[idx].trim_end_matches(';'))?;
    Ok((name, if_exists))
}
