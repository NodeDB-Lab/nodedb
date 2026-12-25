// SPDX-License-Identifier: BUSL-1.1

//! `CREATE AGGREGATE FUNCTION ... LANGUAGE WASM AS <base64>` DDL handler.
//!
//! The WASM aggregate-export validation is retained while the function
//! definition is committed through the replicated catalog-entry path.

use crate::control::planner::wasm::{self, limits::WasmLimits};
use crate::control::security::catalog::FunctionParam;
use crate::control::security::catalog::function_types::*;
use nodedb_sql::parser::preprocess::lex::find_ascii_case_insensitive;

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::{require_tenant_admin, status};
use super::create::{emit_function_put, function_exists, function_taken, propose_function};
use super::parse::{find_matching_paren, parse_parameters, validate_identifier};
use super::wasm_create::parse_wasm_with;

/// Handle `CREATE [OR REPLACE] AGGREGATE FUNCTION <name>(<input_type>)
///         RETURNS <type> LANGUAGE WASM AS '<base64>'`
pub async fn create_wasm_aggregate(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: crate::types::DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "create WASM aggregate functions")?;

    let parsed = parse_aggregate_create(sql)?;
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
        aggregate: true,
    };
    wasm::validate::check_module(wasm_bytes.clone(), contract)
        .await
        .map_err(|e| DdlError::from_error(&e))?;

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| DdlError::internal("system clock"))?
        .as_secs();

    let stored = StoredFunction {
        tenant_id,
        database_id,
        name: parsed.name.clone(),
        parameters: parsed.parameters,
        return_type: parsed.return_type,
        body_sql: wasm::wit::AGGREGATE_BODY.into(),
        compiled_body_sql: None,
        volatility: FunctionVolatility::Volatile,
        security: FunctionSecurity::Invoker,
        language: FunctionLanguage::Wasm,
        wasm_hash: Some(hash),
        wasm_module: Some(wasm_bytes.into()),
        dependencies: vec![],
        wasm_fuel: parsed.limits.fuel.unwrap_or(config.default_fuel),
        wasm_memory: parsed.limits.memory.unwrap_or(config.default_memory_bytes),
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
        &format!("CREATE AGGREGATE FUNCTION {} LANGUAGE WASM", stored.name),
    );

    Ok(status("CREATE AGGREGATE FUNCTION"))
}

struct ParsedAggregateCreate {
    or_replace: bool,
    name: String,
    parameters: Vec<FunctionParam>,
    return_type: String,
    base64_body: String,
    limits: WasmLimits,
}

fn parse_aggregate_create(sql: &str) -> Result<ParsedAggregateCreate, DdlError> {
    let trimmed = sql.trim().trim_end_matches(';').trim();

    let (or_replace, after) = if trimmed
        .get(.."CREATE OR REPLACE AGGREGATE FUNCTION ".len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("CREATE OR REPLACE AGGREGATE FUNCTION "))
    {
        (
            true,
            trimmed
                .get("CREATE OR REPLACE AGGREGATE FUNCTION ".len()..)
                .unwrap_or_default(),
        )
    } else if trimmed
        .get(.."CREATE AGGREGATE FUNCTION ".len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("CREATE AGGREGATE FUNCTION "))
    {
        (
            false,
            trimmed
                .get("CREATE AGGREGATE FUNCTION ".len()..)
                .unwrap_or_default(),
        )
    } else {
        return Err(DdlError::new("42601", "expected CREATE AGGREGATE FUNCTION"));
    };

    let paren_open = after
        .find('(')
        .ok_or_else(|| DdlError::new("42601", "expected '('"))?;
    let name = after
        .get(..paren_open)
        .unwrap_or_default()
        .trim()
        .to_lowercase();
    validate_identifier(&name)?;

    let paren_close = find_matching_paren(after, paren_open)
        .ok_or_else(|| DdlError::new("42601", "unmatched '('"))?;
    let params_str = after.get(paren_open + 1..paren_close).unwrap_or_default();
    let parameters = parse_parameters(params_str)?;

    let rest = after.get(paren_close + 1..).unwrap_or_default().trim();

    if !rest
        .get(.."RETURNS ".len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("RETURNS "))
    {
        return Err(DdlError::new("42601", "expected RETURNS <type>"));
    }
    let after_returns = rest.get("RETURNS ".len()..).unwrap_or_default().trim();

    let lang_pos = find_ascii_case_insensitive(after_returns, "LANGUAGE")
        .ok_or_else(|| DdlError::new("42601", "expected LANGUAGE WASM"))?;
    let return_type = after_returns
        .get(..lang_pos)
        .unwrap_or_default()
        .trim()
        .to_uppercase();

    let after_lang = after_returns
        .get(lang_pos + "LANGUAGE".len()..)
        .unwrap_or_default()
        .trim();
    if !after_lang
        .get(.."WASM".len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("WASM"))
    {
        return Err(DdlError::new("42601", "expected LANGUAGE WASM"));
    }
    let after_wasm = after_lang.get("WASM".len()..).unwrap_or_default().trim();
    let (limits, after_wasm) = parse_wasm_with(after_wasm)?;

    if !after_wasm
        .get(.."AS".len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("AS"))
    {
        return Err(DdlError::new("42601", "expected AS '<base64>'"));
    }
    let body = after_wasm.get("AS".len()..).unwrap_or_default().trim();
    let base64_body = if body.starts_with('\'') && body.ends_with('\'') && body.len() >= 2 {
        body.get(1..body.len() - 1)
            .unwrap_or_default()
            .replace("''", "'")
    } else {
        body.to_string()
    };

    Ok(ParsedAggregateCreate {
        or_replace,
        name,
        parameters,
        return_type,
        base64_body,
        limits,
    })
}

#[cfg(test)]
#[path = "wasm_aggregate_tests.rs"]
mod tests;
