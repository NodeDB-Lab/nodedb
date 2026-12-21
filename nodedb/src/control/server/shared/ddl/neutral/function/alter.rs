// SPDX-License-Identifier: BUSL-1.1

//! `ALTER FUNCTION ... OWNER TO` DDL handler.
//!
//! The catalog path (`propose_and_apply_async` for both OWNER TO and SET
//! (FUEL/MEMORY), plus the `audit_record` calls) runs here. The result is the
//! protocol-neutral [`DdlResult`] / [`DdlError`].

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::sql_parse::parse_ident_token;
use crate::control::state::SharedState;

use super::super::super::catalog::propose_and_apply_async;
use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::{require_owner_candidate, require_tenant_admin, status};

/// Persisted function metadata deliberately excludes WASM bytes. Any ALTER
/// re-proposes the complete module so followers can apply it atomically.
fn attach_wasm_payload_for_reproposal(
    func: &mut crate::control::security::catalog::StoredFunction,
    catalog: &crate::control::security::catalog::SystemCatalog,
) -> Result<(), DdlError> {
    if func.language != crate::control::security::catalog::FunctionLanguage::Wasm {
        return Ok(());
    }
    let hash = func.wasm_hash.as_deref().ok_or_else(|| {
        DdlError::new("55000", "WASM function metadata is missing its module hash")
    })?;
    func.wasm_module = Some(
        crate::control::planner::wasm::store::load_verified_wasm_binary(
            catalog,
            hash,
            crate::control::planner::wasm::WasmConfig::default().max_binary_size,
        )
        .map_err(|error| {
            DdlError::new(
                "55000",
                format!(
                    "cannot alter WASM function: local module '{hash}' is unavailable or invalid: {error}"
                ),
            )
        })?,
    );
    Ok(())
}

/// Handle `ALTER FUNCTION <name> OWNER TO <new_owner>`
pub async fn alter_function(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: crate::types::DatabaseId,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "alter functions")?;

    if parts.len() < 4 {
        return Err(DdlError::new(
            "42601",
            "syntax: ALTER FUNCTION <name> OWNER TO <user> | SET (FUEL=N, MEMORY=N)",
        ));
    }

    let name = parse_ident_token(parts[2])?;
    let action = parts[3].to_uppercase();

    // ALTER FUNCTION <name> SET (FUEL = N, MEMORY = N)
    if action == "SET" {
        return alter_function_limits(state, identity, database_id, &name, parts).await;
    }

    // ALTER FUNCTION <name> OWNER TO <new_owner>
    if action != "OWNER" || parts.len() < 6 || !parts[4].eq_ignore_ascii_case("TO") {
        return Err(DdlError::new(
            "42601",
            "syntax: ALTER FUNCTION <name> OWNER TO <user> | SET (FUEL=N, MEMORY=N)",
        ));
    }

    let new_owner = parts[5].trim_end_matches(';').to_string();

    let tenant_id = identity.tenant_id.as_u64();
    let catalog = state.credentials.catalog();

    let mut func = catalog
        .get_function_in_database(database_id, tenant_id, &name)
        .map_err(|e| DdlError::from_error(&e))?
        .ok_or_else(|| DdlError::new("42883", format!("function '{name}' does not exist")))?;

    require_owner_candidate(state, identity, &new_owner)?;

    let old_owner = func.owner.clone();
    func.owner = new_owner.clone();
    attach_wasm_payload_for_reproposal(&mut func, catalog)?;
    // Route through the same metadata-raft propose path every other
    // parent-replicated ALTER uses. The applier's
    // `owner::put_parent_owner` companion write rebinds the OWNERS
    // table to the new owner cluster-wide — without this, an
    // ALTER FUNCTION OWNER TO updated only the function row's
    // in-band `owner` field and the OWNERS table still resolved the
    // function to the previous owner, silently breaking permission
    // transfer.
    let entry = crate::control::catalog_entry::CatalogEntry::PutFunction(Box::new(func.clone()));
    propose_and_apply_async(state, &entry).await?;

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("ALTER FUNCTION {name} OWNER TO {new_owner} (was: {old_owner})"),
    );

    Ok(status("ALTER FUNCTION"))
}

/// Handle `ALTER FUNCTION <name> SET (FUEL = N, MEMORY = N)`
async fn alter_function_limits(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: crate::types::DatabaseId,
    name: &str,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    let tenant_id = identity.tenant_id.as_u64();
    let catalog = state.credentials.catalog();

    let mut func = catalog
        .get_function_in_database(database_id, tenant_id, name)
        .map_err(|e| DdlError::from_error(&e))?
        .ok_or_else(|| DdlError::new("42883", format!("function '{name}' does not exist")))?;

    // Parse SET (...) from remaining parts.
    let rest = parts[4..].join(" ");
    let rest = rest
        .trim()
        .trim_start_matches('(')
        .trim_end_matches(')')
        .trim_end_matches(';');
    for part in rest.split(',') {
        let kv: Vec<&str> = part.split('=').map(str::trim).collect();
        if kv.len() != 2 {
            continue;
        }
        match kv[0].to_uppercase().as_str() {
            "FUEL" => {
                if let Ok(v) = kv[1].parse::<u64>() {
                    func.wasm_fuel = v;
                }
            }
            "MEMORY" => {
                if let Ok(v) = kv[1].parse::<usize>() {
                    func.wasm_memory = v;
                }
            }
            _ => {}
        }
    }

    attach_wasm_payload_for_reproposal(&mut func, catalog)?;
    let entry = crate::control::catalog_entry::CatalogEntry::PutFunction(Box::new(func.clone()));
    propose_and_apply_async(state, &entry).await?;

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!(
            "ALTER FUNCTION {name} SET (FUEL={}, MEMORY={})",
            func.wasm_fuel, func.wasm_memory
        ),
    );

    Ok(status("ALTER FUNCTION"))
}

#[cfg(test)]
#[path = "alter_tests.rs"]
mod tests;
