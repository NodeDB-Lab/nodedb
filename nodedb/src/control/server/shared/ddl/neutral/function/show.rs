// SPDX-License-Identifier: BUSL-1.1

//! `SHOW FUNCTIONS` DDL handler.
//!
//! Lists all user-defined functions for the current tenant, plus system functions.
//!
//! The catalog reads and row ordering (user-defined functions first, then
//! system functions) run here. The result is a protocol-neutral
//! [`DdlResult::Rows`] with six text columns.

use crate::control::server::response_shape::types::ColumnSpec;
use crate::control::server::response_shape::types::DdlColType;
use serde_json::{Map, Value as JsonValue};

use crate::control::security::catalog::{FunctionLanguage, StoredFunction};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::result::{DdlError, DdlResult};

/// Columns of `show_functions`.
pub(crate) const SHOW_FUNCTIONS_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("name", DdlColType::Text),
    ColumnSpec::new("type", DdlColType::Text),
    ColumnSpec::new("parameters", DdlColType::Text),
    ColumnSpec::new("return_type", DdlColType::Text),
    ColumnSpec::new("volatility", DdlColType::Text),
    ColumnSpec::new("owner", DdlColType::Text),
];

/// Handle `SHOW FUNCTIONS`
///
/// Returns a result set with columns: name, type, parameters, return_type, volatility, owner.
pub fn show_functions(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
) -> Result<Vec<DdlResult>, DdlError> {
    let tenant_id = identity.tenant_id.as_u64();

    let columns = ColumnSpec::names(SHOW_FUNCTIONS_COLUMNS);

    let mut rows: Vec<Map<String, JsonValue>> = Vec::new();

    // User-defined functions from catalog.
    let catalog = state.credentials.catalog();
    let functions = catalog
        .load_functions_in_database(database_id, tenant_id)
        .map_err(|e| DdlError::from_error_in_context("catalog read", &e))?;
    for func in &functions {
        let params_str = func
            .parameters
            .iter()
            .map(|p| format!("{} {}", p.name, p.data_type))
            .collect::<Vec<_>>()
            .join(", ");

        let mut row = Map::new();
        row.insert("name".to_string(), JsonValue::String(func.name.clone()));
        row.insert(
            "type".to_string(),
            JsonValue::String(function_type(func).to_string()),
        );
        row.insert("parameters".to_string(), JsonValue::String(params_str));
        row.insert(
            "return_type".to_string(),
            JsonValue::String(func.return_type.clone()),
        );
        row.insert(
            "volatility".to_string(),
            JsonValue::String(func.volatility.as_str().to_string()),
        );
        row.insert("owner".to_string(), JsonValue::String(func.owner.clone()));
        rows.push(row);
    }

    // System functions (built-in UDFs) — listed with type "system".
    for name in crate::control::planner::context::SYSTEM_FUNCTION_NAMES {
        let mut row = Map::new();
        row.insert("name".to_string(), JsonValue::String(name.to_string()));
        row.insert("type".to_string(), JsonValue::String("system".to_string()));
        row.insert("parameters".to_string(), JsonValue::String(String::new())); // params vary
        row.insert("return_type".to_string(), JsonValue::String(String::new())); // return type varies
        row.insert(
            "volatility".to_string(),
            JsonValue::String("immutable".to_string()),
        );
        row.insert("owner".to_string(), JsonValue::String("system".to_string()));
        rows.push(row);
    }

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(columns, rows))])
}

/// The `type` of a user-defined function.
fn function_type(function: &StoredFunction) -> &'static str {
    match function.language {
        FunctionLanguage::Sql => "expression",
        FunctionLanguage::Wasm if function.is_wasm_aggregate() => "wasm aggregate",
        FunctionLanguage::Wasm => "wasm",
    }
}

#[cfg(test)]
#[path = "show_tests.rs"]
mod tests;
