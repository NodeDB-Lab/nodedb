// SPDX-License-Identifier: BUSL-1.1

//! The protocol-neutral `create_function` handler.
//!
//! The privilege gate, parsing, body compilation/validation, StoredFunction
//! build, catalog propose-and-apply, dependency extraction into the
//! replicated definition, Lite definition-sync broadcast, and the
//! `audit_record` call run here. The result is the protocol-neutral
//! [`DdlResult`] / [`DdlError`].

use nodedb_types::sync::wire::DefinitionSyncMsg;

use crate::control::security::catalog::{FunctionLanguage, StoredFunction};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::catalog::propose_and_apply_async;
use crate::control::server::shared::ddl::neutral::auth_support::{require_tenant_admin, status};
use crate::control::server::shared::ddl::neutral::create_propose::{Created, propose_if_free};
use crate::control::server::shared::ddl::result::{DdlError, DdlResult};
use crate::control::server::shared::session::create_guard::CreateGuard;
use crate::control::state::SharedState;

use super::super::replace::{FunctionKind, FunctionName, check_create};
use super::super::validate::validate_function_body;
use super::deps::extract_dependencies;
use super::parse::{ParsedCreateFunction, parse_create_function};

/// The 42723 refusal for a function name that is already taken.
pub(crate) fn function_taken(name: &str) -> DdlError {
    DdlError::new("42723", format!("function '{name}' already exists"))
}

/// Whether a function of `name` is visible. A catalog-read fault is an error:
/// a create must not go on when the check failed.
pub(crate) fn function_exists(
    state: &SharedState,
    database_id: crate::types::DatabaseId,
    tenant_id: u64,
    name: &str,
) -> Result<bool, DdlError> {
    Ok(state
        .credentials
        .catalog()
        .get_function_in_database(database_id, tenant_id, name)
        .map_err(|e| DdlError::from_error(&e))?
        .is_some())
}

/// Propose function `stored`. A create without `OR REPLACE` checks the name
/// again under the DDL preparation lock, so two concurrent creates of one
/// name cannot both commit.
pub(crate) async fn propose_function(
    state: &SharedState,
    database_id: crate::types::DatabaseId,
    stored: &StoredFunction,
    or_replace: bool,
) -> Result<(), DdlError> {
    let entry = crate::control::catalog_entry::CatalogEntry::PutFunction(Box::new(stored.clone()));
    if or_replace {
        return propose_and_apply_async(state, &entry).await.map(|_| ());
    }
    let (tenant_id, name) = (stored.tenant_id, stored.name.as_str());
    let guard = CreateGuard::new("function", name, {
        let name = name.to_string();
        move |state| function_exists(state, database_id, tenant_id, &name)
    });
    let created = propose_if_free(state, entry, guard).await?;
    match created {
        Created::Taken => Err(function_taken(name)),
        Created::Proposed { .. } => Ok(()),
    }
}

/// Handle `CREATE [OR REPLACE] FUNCTION <name>(<params>) RETURNS
/// <type> [IMMUTABLE|STABLE|VOLATILE] AS <body>`.
///
/// Requires superuser or tenant_admin — function bodies are SQL
/// expressions that can reference any collection, so creation is
/// a privileged operation.
pub async fn create_function(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: crate::types::DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "create functions")?;

    let parsed = parse_create_function(sql)?;
    let tenant_id = identity.tenant_id.as_u64();

    let catalog = state.credentials.catalog();

    check_create(
        catalog,
        FunctionName {
            database_id,
            tenant_id,
            name: &parsed.name,
        },
        FunctionKind::Sql,
        parsed.or_replace,
    )?;

    // Detect body kind and compile/validate accordingly.
    use crate::control::planner::procedural::ast::BodyKind;
    let compiled_body_sql = match BodyKind::detect(&parsed.body_sql) {
        BodyKind::Expression => {
            validate_function_body(&parsed)?;
            None
        }
        BodyKind::Procedural => {
            let block = crate::control::planner::procedural::parse_block(&parsed.body_sql)
                .map_err(|e| DdlError::new("42601", format!("procedural parse error: {e}")))?;

            crate::control::planner::procedural::validate_function_block(&block)
                .map_err(|e| DdlError::new("42601", format!("procedural validation: {e}")))?;

            let compiled = crate::control::planner::procedural::compile_to_sql(&block)
                .map_err(|e| DdlError::new("42601", format!("procedural compile: {e}")))?;

            // Validate the compiled expression via DataFusion.
            let compiled_parsed = ParsedCreateFunction {
                or_replace: parsed.or_replace,
                name: parsed.name.clone(),
                parameters: parsed.parameters.clone(),
                return_type: parsed.return_type.clone(),
                volatility: parsed.volatility,
                body_sql: compiled.clone(),
            };
            validate_function_body(&compiled_parsed)?;

            Some(compiled)
        }
    };

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| DdlError::internal("system clock before UNIX epoch"))?
        .as_secs();

    let mut stored = StoredFunction {
        tenant_id,
        database_id,
        name: parsed.name.clone(),
        parameters: parsed.parameters,
        return_type: parsed.return_type,
        body_sql: parsed.body_sql,
        compiled_body_sql,
        volatility: parsed.volatility,
        security: crate::control::security::catalog::FunctionSecurity::default(),
        language: FunctionLanguage::Sql,
        wasm_hash: None,
        wasm_module: None,
        dependencies: vec![],
        wasm_fuel: 1_000_000,
        wasm_memory: 16 * 1024 * 1024,
        owner: identity.username.clone(),
        created_at: now,
        descriptor_version: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    };

    // The complete dependency list is part of the replicated definition so
    // followers replace the same catalog row atomically with the function.
    stored.dependencies = extract_dependencies(&stored);

    // Propose through the metadata raft group. Every node's applier
    // writes the function record to local redb and clears the
    // parsed block cache so subsequent calls re-parse the new body.
    // Ownership replicates through the parent `PutFunction`
    // post_apply on every node — `stored.owner` carries the creator
    // and `apply::function::put` installs the owner record, this node
    // included.
    propose_function(state, database_id, &stored, parsed.or_replace).await?;

    // Broadcast to connected Lite sessions after the catalog commit is durable.
    emit_function_put(state, &stored);

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("CREATE FUNCTION {}", stored.name),
    );

    Ok(status("CREATE FUNCTION"))
}

/// Broadcast the stored function to all connected Lite sessions.
///
/// Called after `propose_and_apply` succeeds — the catalog mutation is
/// durable before this runs, so no Lite client can receive a definition
/// that gets rolled back.
pub(crate) fn emit_function_put(state: &SharedState, stored: &StoredFunction) {
    match sync_message(stored) {
        Ok(msg) => {
            state.definition_sync_fanout.broadcast(&msg);
        }
        Err(e) => {
            tracing::warn!(
                name = %stored.name,
                error = %e,
                "definition_sync: failed to serialize function payload; skipping broadcast"
            );
        }
    }
}

/// The message that leaves Lite with `stored`, or with no function of its name.
///
/// Lite evaluates SQL bodies only. A WASM function has none, so its message
/// removes the SQL function it replaced.
fn sync_message(stored: &StoredFunction) -> Result<DefinitionSyncMsg, sonic_rs::Error> {
    let (action, payload) = match stored.language {
        FunctionLanguage::Sql => ("put", lite_definition(stored)?),
        FunctionLanguage::Wasm => ("delete", Vec::new()),
    };
    Ok(DefinitionSyncMsg {
        tenant_id: stored.tenant_id,
        database_id: stored.database_id.as_u64(),
        definition_type: "function".into(),
        name: stored.name.clone(),
        action: action.into(),
        payload,
    })
}

/// The JSON of the fields `LiteStoredFunction` has.
fn lite_definition(stored: &StoredFunction) -> Result<Vec<u8>, sonic_rs::Error> {
    let lite_params: Vec<serde_json::Value> = stored
        .parameters
        .iter()
        .map(|p| serde_json::json!({ "name": p.name, "data_type": p.data_type }))
        .collect();
    sonic_rs::to_vec(&serde_json::json!({
        "name": stored.name,
        "parameters": lite_params,
        "return_type": stored.return_type,
        "body_sql": stored.body_sql,
        "owner": stored.owner,
        "created_at": stored.created_at,
    }))
}

#[cfg(test)]
#[path = "handler_tests.rs"]
mod tests;
