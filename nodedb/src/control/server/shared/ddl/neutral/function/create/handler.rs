// SPDX-License-Identifier: BUSL-1.1

//! The protocol-neutral `create_function` handler.
//!
//! The privilege gate, parsing, body compilation/validation, StoredFunction
//! build, catalog propose-and-apply, dependency extraction into the
//! replicated definition, and the `audit_record` call run here. The result is the protocol-neutral
//! [`DdlResult`] / [`DdlError`].

use crate::control::security::catalog::{FunctionLanguage, StoredFunction};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::neutral::auth_support::{require_tenant_admin, status};
use crate::control::server::shared::ddl::result::{DdlError, DdlResult};
use crate::control::state::SharedState;

use super::super::replace::{FunctionKind, FunctionName, check_create, propose_created};
use super::super::validate::validate_function_body;
use super::deps::extract_dependencies;
use super::parse::{ParsedCreateFunction, parse_create_function};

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
    propose_created(state, &stored, parsed.or_replace).await?;

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("CREATE FUNCTION {}", stored.name),
    );

    Ok(status("CREATE FUNCTION"))
}
