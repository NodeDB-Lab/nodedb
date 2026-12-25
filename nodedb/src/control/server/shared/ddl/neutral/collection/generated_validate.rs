// SPDX-License-Identifier: BUSL-1.1

//! DDL-time validation for `GENERATED ALWAYS AS (...) STORED` column
//! expressions.
//!
//! Refuses:
//! - Unknown column dependencies on declared-column engines (`42703`).
//! - Calls to unknown functions (`42883`).
//! - Calls to user-defined functions (`0A000`), because generated columns are
//!   evaluated without Control-Plane UDF runtime state.

use nodedb_sql::ddl_ast::collection_type::{collect_function_calls, parse_generated_clause};
use nodedb_sql::functions::FunctionRegistry;
use nodedb_types::error::sqlstate;
use nodedb_types::{CollectionType, DatabaseId, DocumentMode};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::state::SharedState;

/// Validate every `GENERATED ALWAYS AS (...)` clause in `columns`.
pub(crate) fn validate_generated_columns(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    collection_type: &CollectionType,
    columns: &[(String, String)],
) -> Result<(), DdlError> {
    let check_columns = !matches!(
        collection_type,
        CollectionType::Document(DocumentMode::Schemaless)
    );
    let declared_names: Vec<&str> = columns.iter().map(|(name, _)| name.as_str()).collect();
    let registry = FunctionRegistry::new();

    for (col_name, type_str) in columns {
        let Some(clause) =
            parse_generated_clause(type_str).map_err(|e| DdlError::new("42601", e.to_string()))?
        else {
            continue;
        };
        validate_one_generated_expr(
            state,
            identity,
            database_id,
            col_name,
            &clause.expr_json,
            &clause.deps,
            if check_columns {
                Some(&declared_names)
            } else {
                None
            },
            &registry,
        )?;
    }
    Ok(())
}

/// Validate one parsed generated expression against optional declared column
/// names, built-in SQL functions, and registered user-defined functions.
#[allow(clippy::too_many_arguments)]
pub(crate) fn validate_one_generated_expr(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    col_name: &str,
    expr_json: &str,
    deps: &[String],
    declared_names: Option<&[&str]>,
    registry: &FunctionRegistry,
) -> Result<(), DdlError> {
    if let Some(names) = declared_names {
        for dep in deps {
            if dep == nodedb_query::expr::WHOLE_ROW_COLUMN {
                continue;
            }
            if !names.iter().any(|name| name.eq_ignore_ascii_case(dep)) {
                return Err(DdlError::new(
                    sqlstate::UNDEFINED_COLUMN,
                    format!(
                        "GENERATED expression for '{col_name}' references unknown column '{dep}'"
                    ),
                ));
            }
        }
    }

    let expr: nodedb_query::expr::SqlExpr = sonic_rs::from_str(expr_json).map_err(|e| {
        DdlError::new(
            "42601",
            format!("GENERATED expression for '{col_name}' could not be decoded: {e}"),
        )
    })?;
    let mut fn_calls = Vec::new();
    collect_function_calls(&expr, &mut fn_calls);

    let catalog = state.credentials.catalog();
    let tenant_id = identity.tenant_id.as_u64();
    for fn_name in fn_calls {
        if registry.lookup(&fn_name).is_some() {
            continue;
        }
        let is_udf = catalog
            .get_function_in_database(database_id, tenant_id, &fn_name)
            .map_err(|e| DdlError::from_error(&e))?
            .is_some()
            || catalog
                .get_function_in_database(database_id, tenant_id, &fn_name.to_lowercase())
                .map_err(|e| DdlError::from_error(&e))?
                .is_some();
        if is_udf {
            return Err(DdlError::new(
                sqlstate::FEATURE_NOT_SUPPORTED,
                format!(
                    "GENERATED expression for '{col_name}' calls user-defined function \
                     '{fn_name}': generated columns do not support user-defined functions"
                ),
            ));
        }
        return Err(DdlError::new(
            sqlstate::UNDEFINED_FUNCTION,
            format!(
                "GENERATED expression for '{col_name}' is invalid: function {fn_name}() does not \
                 exist"
            ),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collect_function_calls_finds_nested_calls() {
        let (expr, deps) =
            nodedb_query::expr_parse::parse_generated_expr("coalesce(upper(name), 'x')")
                .expect("parse");
        let mut calls = Vec::new();
        collect_function_calls(&expr, &mut calls);
        assert_eq!(deps, vec!["name".to_string()]);
        assert_eq!(calls.len(), 1);
        assert!(calls[0].eq_ignore_ascii_case("upper"));
    }
}
