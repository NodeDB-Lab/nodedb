// SPDX-License-Identifier: BUSL-1.1

//! `ALTER FUNCTION ... OWNER TO` DDL handler.
//!
//! The catalog path (`propose_and_apply_async` for both OWNER TO and SET
//! (FUEL/MEMORY), plus the `audit_record` calls) runs here. The result is the
//! protocol-neutral [`DdlResult`] / [`DdlError`].

use crate::control::catalog_entry::CatalogEntry;
use crate::control::planner::wasm::store::attach_module;
use crate::control::planner::wasm::validate::check_function;
use crate::control::planner::wasm::{WasmConfig, limits::WasmLimits, limits::parse_limits};
use crate::control::security::catalog::{StoredFunction, SystemCatalog};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::neutral::rewrite_propose::propose_rewrite;
use crate::control::server::shared::ddl::sql_parse::parse_ident_token;
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::{require_owner_candidate, require_tenant_admin, status};

/// Persisted function metadata deliberately excludes WASM bytes. Any ALTER
/// re-proposes the complete module so followers can apply it atomically.
fn attach_wasm_payload_for_reproposal(
    func: &mut crate::control::security::catalog::StoredFunction,
    catalog: &crate::control::security::catalog::SystemCatalog,
) -> Result<(), DdlError> {
    attach_module(func, catalog).map_err(|error| {
        DdlError::new(
            "55000",
            format!(
                "cannot alter WASM function '{}': its module is unavailable or invalid: {error}",
                func.name
            ),
        )
    })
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
    require_owner_candidate(state, identity, &new_owner)?;

    let mut old_owner = String::new();
    rewrite_function(state, database_id, tenant_id, &name, |func, catalog| {
        old_owner = std::mem::replace(&mut func.owner, new_owner.clone());
        attach_wasm_payload_for_reproposal(func, catalog)
    })
    .await?;

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("ALTER FUNCTION {name} OWNER TO {new_owner} (was: {old_owner})"),
    );

    Ok(status("ALTER FUNCTION"))
}

/// Read `(FUEL = n, MEMORY = n)`, with or without a closing semicolon.
fn parse_set_list(text: &str) -> Result<WasmLimits, DdlError> {
    let text = text.trim().trim_end_matches(';').trim_end();
    let Some(inner) = text.strip_prefix('(').and_then(|t| t.strip_suffix(')')) else {
        return Err(DdlError::new(
            "42601",
            "syntax: ALTER FUNCTION <name> SET (FUEL=N, MEMORY=N)",
        ));
    };
    parse_limits(inner, &WasmConfig::default()).map_err(|e| DdlError::new("42601", e.to_string()))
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

    let limits = parse_set_list(&parts[4..].join(" "))?;
    if limits.memory.is_some() {
        let catalog = state.credentials.catalog();
        let mut preview = catalog
            .get_function_in_database(database_id, tenant_id, name)
            .map_err(|e| DdlError::from_error(&e))?
            .ok_or_else(|| DdlError::new("42883", format!("function '{name}' does not exist")))?;
        if preview.language != crate::control::security::catalog::FunctionLanguage::Wasm {
            return Err(DdlError::new(
                "0A000",
                format!("function '{name}' is not a WASM function: FUEL and MEMORY do not apply"),
            ));
        }
        preview.wasm_fuel = limits.fuel.unwrap_or(preview.wasm_fuel);
        preview.wasm_memory = limits.memory.unwrap_or(preview.wasm_memory);
        attach_wasm_payload_for_reproposal(&mut preview, catalog)?;
        // The module's first memory size fits the new limit.
        check_function(&preview)
            .await
            .map_err(|e| DdlError::from_error(&e))?;
    }
    let func = rewrite_function(state, database_id, tenant_id, name, |func, catalog| {
        if func.language != crate::control::security::catalog::FunctionLanguage::Wasm {
            return Err(DdlError::new(
                "0A000",
                format!("function '{name}' is not a WASM function: FUEL and MEMORY do not apply"),
            ));
        }
        func.wasm_fuel = limits.fuel.unwrap_or(func.wasm_fuel);
        func.wasm_memory = limits.memory.unwrap_or(func.wasm_memory);
        attach_wasm_payload_for_reproposal(func, catalog)
    })
    .await?;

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

/// Rewrite the function `name` from the row read under the lock.
async fn rewrite_function(
    state: &SharedState,
    database_id: crate::types::DatabaseId,
    tenant_id: u64,
    name: &str,
    edit: impl FnOnce(&mut StoredFunction, &SystemCatalog) -> Result<(), DdlError> + Send,
) -> Result<StoredFunction, DdlError> {
    let catalog = state.credentials.catalog();
    let (_, planned) = propose_rewrite(
        state,
        |catalog| catalog.get_function_in_database(database_id, tenant_id, name),
        DdlError::new("42883", format!("function '{name}' does not exist")),
        |func| edit(func, catalog).map(|()| Vec::new()),
        |func| CatalogEntry::PutFunction(Box::new(func)),
    )
    .await?;
    Ok(planned)
}

#[cfg(test)]
#[path = "alter_tests.rs"]
mod tests;
