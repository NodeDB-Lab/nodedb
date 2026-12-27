// SPDX-License-Identifier: BUSL-1.1

//! The protocol-neutral `create_procedure` handler.
//!
//! The privilege gate, parsing, or-replace pre-check, body parse validation,
//! StoredProcedure build, catalog propose-and-apply, routability extraction,
//! and the `audit_record` call run here. The
//! result is the protocol-neutral [`DdlResult`] / [`DdlError`].

use crate::control::security::catalog::procedure_types::StoredProcedure;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::catalog::propose_and_apply_async;
use crate::control::server::shared::ddl::neutral::auth_support::{require_tenant_admin, status};
use crate::control::server::shared::ddl::neutral::create_propose::{Created, propose_if_free};
use crate::control::server::shared::ddl::result::{DdlError, DdlResult};
use crate::control::server::shared::session::create_guard::CreateGuard;
use crate::control::state::SharedState;

use super::parse::parse_create_procedure;
use super::routability::extract_routability;

/// Handle `CREATE [OR REPLACE] PROCEDURE ...`
pub async fn create_procedure(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: crate::types::DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "create procedures")?;

    let parsed = parse_create_procedure(sql)?;
    let tenant_id = identity.tenant_id.as_u64();

    // The check runs again under the DDL preparation lock, so two concurrent
    // creates of one procedure cannot both commit. A catalog-read fault stops
    // the create: it must not pass as "no procedure".
    let name = parsed.name.as_str();
    let duplicate = || DdlError::new("42723", format!("procedure '{name}' already exists"));
    let guard = CreateGuard::new("procedure", name, {
        let name = name.to_string();
        move |state| {
            Ok(state
                .credentials
                .catalog()
                .get_procedure_in_database(database_id, tenant_id, &name)
                .map_err(|e| DdlError::from_error(&e))?
                .is_some())
        }
    });
    if !parsed.or_replace && guard.taken(state)? {
        return Err(duplicate());
    }

    // Validate body parses as procedural SQL.
    crate::control::planner::procedural::parse_block(&parsed.body_sql)
        .map_err(|e| DdlError::new("42601", format!("procedure body parse error: {e}")))?;

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| DdlError::internal("system clock before UNIX epoch"))?
        .as_secs();

    let routability = extract_routability(&parsed.body_sql);

    let stored = StoredProcedure {
        tenant_id,
        database_id,
        name: parsed.name.clone(),
        parameters: parsed.parameters,
        body_sql: parsed.body_sql,
        max_iterations: parsed.max_iterations,
        timeout_secs: parsed.timeout_secs,
        routability,
        owner: identity.username.clone(),
        created_at: now,
        descriptor_version: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    };

    // Replicate through the metadata raft group. Every node's
    // applier writes the record to local redb and clears the
    // parsed block cache so the next CALL re-parses the new body.
    let entry = crate::control::catalog_entry::CatalogEntry::PutProcedure(Box::new(stored.clone()));
    if parsed.or_replace {
        propose_and_apply_async(state, &entry).await?;
    } else if propose_if_free(state, entry, guard).await? == Created::Taken {
        return Err(duplicate());
    }

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("CREATE PROCEDURE {}", stored.name),
    );

    Ok(status("CREATE PROCEDURE"))
}
