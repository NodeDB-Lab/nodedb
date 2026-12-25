// SPDX-License-Identifier: BUSL-1.1

//! `CREATE FUNCTION ... LANGUAGE WASM AS <base64>` DDL handler.
//!
//! Parses WASM function DDL, decodes the base64 binary, validates it,
//! carries it in the replicated function proposal, and registers the function
//! through the catalog-entry path.

use crate::control::planner::wasm::{self, limits::WasmLimits, limits::parse_limits};
use crate::control::security::catalog::{
    FunctionLanguage, FunctionParam, FunctionSecurity, FunctionVolatility, StoredFunction,
};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::{require_tenant_admin, status};
use super::create::{emit_function_put, function_exists, function_taken, propose_function};
use super::parse::parse_function_header;

/// Handle `CREATE [OR REPLACE] FUNCTION ... LANGUAGE WASM AS '<base64>'`
pub async fn create_wasm_function(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: crate::types::DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "create WASM functions")?;

    let parsed = parse_wasm_create(sql)?;
    let tenant_id = identity.tenant_id.as_u64();

    if !parsed.or_replace && function_exists(state, database_id, tenant_id, &parsed.name)? {
        return Err(function_taken(&parsed.name));
    }

    // Decode base64 binary.
    use base64::Engine;
    let wasm_bytes = base64::engine::general_purpose::STANDARD
        .decode(&parsed.base64_body)
        .map_err(|e| DdlError::new("42601", format!("invalid base64: {e}")))?;

    // Validate before proposal; the applier stores the blob on every node.
    let config = wasm::WasmConfig::default();
    let hash = wasm::store::validate_wasm_binary(&wasm_bytes, config.max_binary_size)
        .map_err(|e| DdlError::new("42601", e.to_string()))?;

    let contract = wasm::validate::ModuleContract {
        function: parsed.name.clone(),
        parameter_types: parsed
            .parameters
            .iter()
            .map(|p| p.data_type.clone())
            .collect(),
        return_type: parsed.return_type.clone(),
        aggregate: false,
    };
    wasm::validate::check_module(wasm_bytes.clone(), contract)
        .await
        .map_err(|e| DdlError::from_error(&e))?;

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| DdlError::internal("system clock before UNIX epoch"))?
        .as_secs();

    let stored = StoredFunction {
        tenant_id,
        database_id,
        name: parsed.name.clone(),
        parameters: parsed.parameters,
        return_type: parsed.return_type,
        body_sql: String::new(), // WASM functions have no SQL body
        compiled_body_sql: None,
        volatility: FunctionVolatility::Volatile, // WASM = always volatile
        security: FunctionSecurity::Invoker,
        language: FunctionLanguage::Wasm,
        wasm_hash: Some(hash),
        wasm_module: Some(wasm_bytes.into()),
        dependencies: vec![],
        wasm_fuel: parsed.fuel.unwrap_or(config.default_fuel),
        wasm_memory: parsed.memory.unwrap_or(config.default_memory_bytes),
        owner: identity.username.clone(),
        created_at: now,
        descriptor_version: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    };

    propose_function(state, database_id, &stored, parsed.or_replace).await?;
    emit_function_put(state, &stored);

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("CREATE FUNCTION {} LANGUAGE WASM", stored.name),
    );

    Ok(status("CREATE FUNCTION"))
}

// ─── Parsing ────────────────────────────────────────────────────────────────

struct ParsedWasmCreate {
    or_replace: bool,
    name: String,
    parameters: Vec<FunctionParam>,
    return_type: String,
    base64_body: String,
    fuel: Option<u64>,
    memory: Option<usize>,
}

/// Parse: CREATE [OR REPLACE] FUNCTION name(params) RETURNS type LANGUAGE WASM
///        [WITH (FUEL = N, MEMORY = N)] AS '<base64>'
fn parse_wasm_create(sql: &str) -> Result<ParsedWasmCreate, DdlError> {
    let header = parse_function_header(sql, &["LANGUAGE"])?;

    // rest starts with "LANGUAGE ..."
    let after_lang_kw = if header
        .rest
        .get(.."LANGUAGE".len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("LANGUAGE"))
    {
        header.rest.get("LANGUAGE".len()..).unwrap_or_default()
    } else {
        &header.rest
    };
    let after_lang = after_lang_kw.trim();
    if !after_lang
        .get(.."WASM".len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("WASM"))
    {
        return Err(DdlError::new("42601", "expected LANGUAGE WASM"));
    }
    let after_wasm = after_lang.get("WASM".len()..).unwrap_or_default().trim();

    // Optional WITH (FUEL = N, MEMORY = N)
    let (limits, after_with) = parse_wasm_with(after_wasm)?;

    // AS '<base64>'
    if !after_with
        .get(.."AS".len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("AS"))
    {
        return Err(DdlError::new("42601", "expected AS '<base64>'"));
    }
    let body_part = after_with.get("AS".len()..).unwrap_or_default().trim();

    // Extract string literal.
    let base64_body =
        if body_part.starts_with('\'') && body_part.ends_with('\'') && body_part.len() >= 2 {
            body_part
                .get(1..body_part.len() - 1)
                .unwrap_or_default()
                .replace("''", "'")
        } else {
            body_part.to_string()
        };

    if base64_body.is_empty() {
        return Err(DdlError::new("42601", "WASM binary body is empty"));
    }

    Ok(ParsedWasmCreate {
        or_replace: header.or_replace,
        name: header.name,
        parameters: header.parameters,
        return_type: header.return_type,
        base64_body,
        fuel: limits.fuel,
        memory: limits.memory,
    })
}

pub(super) fn parse_wasm_with(s: &str) -> Result<(WasmLimits, &str), DdlError> {
    if !s
        .get(.."WITH".len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("WITH"))
    {
        return Ok((WasmLimits::default(), s));
    }
    let after = s.get("WITH".len()..).unwrap_or_default().trim_start();
    let Some(body) = after.strip_prefix('(') else {
        return Err(DdlError::new("42601", "expected '(' after WITH"));
    };
    let Some((inner, rest)) = body.split_once(')') else {
        return Err(DdlError::new("42601", "unmatched '(' in WITH"));
    };
    let limits = parse_limits(inner, &wasm::WasmConfig::default())
        .map_err(|e| DdlError::new("42601", e.to_string()))?;
    Ok((limits, rest.trim()))
}

#[cfg(test)]
#[path = "wasm_create_tests.rs"]
mod tests;
