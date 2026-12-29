// SPDX-License-Identifier: BUSL-1.1

//! `CALL <procedure>(args)` execution handler.
//!
//! The CALL parsing, catalog resolution, argument binding, budgeted body
//! execution, and OUT parameter extraction run here. The result is the
//! protocol-neutral [`DdlResult`] / [`DdlError`]. The OUT-parameter result set
//! carries text columns.

use crate::control::planner::procedural::executor::bindings::RowBindings;
use crate::control::planner::procedural::executor::core::StatementExecutor;
use crate::control::planner::procedural::executor::fuel::ExecutionBudget;
use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::catalog::procedure_types::ParamDirection;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::server::shared::authorization::authorize_database;
use crate::control::server::shared::ddl::sql_parse::{
    parse_constant_sql_value_with_session, parse_ident_token,
};
use crate::control::server::shared::ddl::sql_split::split_values;
use crate::control::server::shared::session::{DmlTxnCtx, TransactionState};
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::parens::find_matching_paren;

/// Handle `CALL <procedure>(arg1, arg2, ...)`.
///
/// Inside a transaction block the body joins the block: its writes commit and
/// roll back with it. Outside one the body runs in its own transaction.
pub async fn call_procedure(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: crate::types::DatabaseId,
    sql: &str,
    txn_ctx: &DmlTxnCtx<'_>,
    read_only: bool,
) -> Result<Vec<DdlResult>, DdlError> {
    let (name, args) = parse_call(sql)?;
    let tenant_id = identity.tenant_id;

    let audit = ArcAuditEmitter(std::sync::Arc::clone(&state.audit));
    authorize_database(identity, database_id, &audit)
        .map_err(|error| DdlError::new("42501", error.resource().to_string()))?;
    if !state
        .permissions
        .check_procedure(identity, database_id, &name, &state.roles, &audit)
    {
        return Err(DdlError::new(
            "42501",
            format!("permission denied: EXECUTE on procedure '{name}'"),
        ));
    }

    let catalog = state.credentials.catalog();

    let proc = catalog
        .get_procedure_in_database(database_id, tenant_id.as_u64(), &name)
        .map_err(|e| DdlError::from_error(&e))?
        .ok_or_else(|| DdlError::new("42883", format!("procedure '{name}' does not exist")))?;

    // Validate argument count matches IN parameters.
    let in_params: Vec<_> = proc
        .parameters
        .iter()
        .filter(|p| matches!(p.direction, ParamDirection::In | ParamDirection::InOut))
        .collect();

    if args.len() != in_params.len() {
        return Err(DdlError::new(
            "42601",
            format!(
                "procedure '{}' expects {} argument(s), got {}",
                name,
                in_params.len(),
                args.len()
            ),
        ));
    }

    let current_database = catalog
        .get_database_name_by_id(database_id)
        .ok()
        .flatten()
        .unwrap_or_else(|| "default".to_owned());
    let session = nodedb_sql::SessionEvalContext::default()
        .with_current_user(&identity.username)
        .with_session_user(&identity.username)
        .with_current_database(current_database);
    let crs = crate::control::crs_context::crs_context_for(state);

    // Parse every argument as a single constant value and re-render safely.
    let mut param_map = std::collections::HashMap::with_capacity(in_params.len());
    for (idx, (param, raw_arg)) in in_params.iter().zip(args.iter()).enumerate() {
        let value =
            parse_constant_sql_value_with_session(raw_arg, &crs, &session).map_err(|e| {
                DdlError::new(
                    "42804",
                    format!(
                        "CALL argument {} for parameter '{}' must be a constant value: {e}",
                        idx + 1,
                        param.name
                    ),
                )
            })?;
        param_map.insert(
            param.name.clone(),
            crate::control::planner::procedural::executor::bindings::binding_sql_literal(&value),
        );
    }
    let bindings = RowBindings::with_params(param_map);

    // Parse the procedure body.
    let block = crate::control::planner::procedural::parse_block(&proc.body_sql)
        .map_err(|e| DdlError::new("42601", format!("procedure body parse error: {e}")))?;

    // Execute with fuel metering and timeout. Every statement stages into a
    // transaction: the client's open block, or one of its own that COMMIT,
    // ROLLBACK and the body's end resolve.
    let mut budget = ExecutionBudget::new(proc.max_iterations, proc.timeout_secs)
        .map_err(|e| DdlError::from_error(&e))?;
    let mut executor = StatementExecutor::with_source_in_database(
        state,
        identity.clone(),
        tenant_id,
        database_id,
        0,
        crate::event::EventSource::User,
    )
    .with_read_only(read_only);
    if txn_ctx.sessions.transaction_state(txn_ctx.session_id) == TransactionState::InBlock {
        executor = executor.joined_into(txn_ctx);
    }

    // Every error keeps its own SQLSTATE and code. A `RAISE EXCEPTION`
    // carries `P0001` from its statement.
    executor
        .execute_block_with_budget(&block, &bindings, &mut budget)
        .await
        .map_err(|e| DdlError::from_error(&e))?;
    // A procedure runs with no cross-shard origin, so it holds no cross-node
    // write. Its `PUBLISH TO` messages commit in its transaction's redo record.

    // Check for OUT parameter values.
    let out_params: Vec<_> = proc
        .parameters
        .iter()
        .filter(|p| matches!(p.direction, ParamDirection::Out | ParamDirection::InOut))
        .collect();

    if out_params.is_empty() {
        return Ok(vec![DdlResult::Status {
            command: "CALL".to_string(),
            rows_affected: None,
        }]);
    }

    // Return OUT values as a single-row result set.
    let out_values = executor.take_out_values();
    Ok(build_out_response(&out_params, &out_values))
}

/// Build a single-row result set from OUT parameter values.
fn build_out_response(
    out_params: &[&crate::control::security::catalog::procedure_types::ProcedureParam],
    out_values: &std::collections::HashMap<String, nodedb_types::Value>,
) -> Vec<DdlResult> {
    let columns: Vec<String> = out_params.iter().map(|p| p.name.clone()).collect();

    let mut row = serde_json::Map::new();
    for param in out_params {
        let value = out_values
            .get(&param.name)
            // Also check __return for single-OUT-param procedures using RETURN.
            .or_else(|| {
                if out_params.len() == 1 {
                    out_values.get("__return")
                } else {
                    None
                }
            });
        let text = match value {
            Some(nodedb_types::Value::Null) | None => String::new(),
            Some(nodedb_types::Value::String(s)) => s.clone(),
            Some(v) => v.to_sql_literal(),
        };
        row.insert(param.name.clone(), serde_json::Value::String(text));
    }

    vec![DdlResult::Rows(ShapedRows::text_rows(columns, vec![row]))]
}

/// Parse `CALL <name>(arg1, arg2, ...)`.
///
/// Returns `(procedure_name, argument_values_as_sql_strings)`.
fn parse_call(sql: &str) -> Result<(String, Vec<String>), DdlError> {
    let trimmed = sql.trim();

    let Some(rest) = nodedb_types::strip_prefix_ascii_case_insensitive(trimmed, "CALL") else {
        return Err(DdlError::new("42601", "expected CALL <procedure>(...)"));
    };
    if !rest.chars().next().is_some_and(|c| c.is_ascii_whitespace()) {
        return Err(DdlError::new("42601", "expected CALL <procedure>(...)"));
    }
    let after_call = rest.trim_start();

    // Find the paren that starts the argument list (outside quoted identifiers).
    let paren_pos = find_call_open_paren(after_call)
        .ok_or_else(|| DdlError::new("42601", "expected '(' after procedure name in CALL"))?;

    let name = parse_ident_token(after_call.get(..paren_pos).unwrap_or_default().trim())?;

    // Extract arguments between parens.
    let close_paren = find_matching_paren(after_call, paren_pos)
        .ok_or_else(|| DdlError::new("42601", "unmatched '(' in CALL"))?;

    let tail = after_call.get(close_paren + 1..).unwrap_or_default();
    check_trailing_call_tail(tail)?;

    let args_str = after_call
        .get(paren_pos + 1..close_paren)
        .unwrap_or_default();
    let args = split_call_args(args_str)?;

    Ok((name, args))
}

fn find_call_open_paren(s: &str) -> Option<usize> {
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'"' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'"' {
                    i += 1;
                    if bytes.get(i) == Some(&b'"') {
                        i += 1;
                    } else {
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            continue;
        }
        if bytes[i] == b'(' {
            return Some(i);
        }
        i += 1;
    }
    None
}

fn check_trailing_call_tail(tail: &str) -> Result<(), DdlError> {
    use nodedb_sql::parser::preprocess::lex::{SqlSegment, segments};
    let mut seen_semicolon = false;
    for seg in segments(tail) {
        match seg {
            SqlSegment::LineComment(_) | SqlSegment::BlockComment(_) => {}
            SqlSegment::Text(t) => {
                for ch in t.chars() {
                    if ch.is_ascii_whitespace() {
                        continue;
                    }
                    if ch == ';' && !seen_semicolon {
                        seen_semicolon = true;
                        continue;
                    }
                    return Err(DdlError::new(
                        "42601",
                        "unexpected trailing tokens after CALL argument list",
                    ));
                }
            }
            SqlSegment::SingleQuotedString(_) | SqlSegment::QuotedIdent(_) => {
                return Err(DdlError::new(
                    "42601",
                    "unexpected trailing tokens after CALL argument list",
                ));
            }
        }
    }
    Ok(())
}

/// Split comma-separated arguments, respecting brackets, parens, quotes, and
/// comments, while refusing empty argument slots or trailing commas.
fn split_call_args(s: &str) -> Result<Vec<String>, DdlError> {
    use nodedb_sql::parser::preprocess::lex::{SqlSegment, segments};
    let has_code = segments(s).into_iter().any(|seg| match seg {
        SqlSegment::SingleQuotedString(_) | SqlSegment::QuotedIdent(_) => true,
        SqlSegment::Text(t) => !t.trim().is_empty(),
        SqlSegment::LineComment(_) | SqlSegment::BlockComment(_) => false,
    });
    if !has_code {
        return Ok(Vec::new());
    }

    let pieces = split_values(s).map_err(|e| DdlError::new("42601", e))?;
    let dialect = sqlparser::dialect::PostgreSqlDialect {};
    let tokens = sqlparser::tokenizer::Tokenizer::new(&dialect, s)
        .tokenize()
        .map_err(|e| DdlError::new("42601", format!("malformed CALL arguments: {e}")))?;
    let last_non_ws = tokens.iter().rev().find(|t| {
        !matches!(
            t,
            sqlparser::tokenizer::Token::Whitespace(_) | sqlparser::tokenizer::Token::EOF
        )
    });
    if matches!(last_non_ws, Some(sqlparser::tokenizer::Token::Comma)) {
        return Err(DdlError::new("42601", "trailing comma in CALL arguments"));
    }

    let mut args = Vec::with_capacity(pieces.len());
    for piece in pieces {
        let arg = piece.trim();
        if arg.is_empty() {
            return Err(DdlError::new("42601", "empty argument in CALL"));
        }
        args.push(arg.to_string());
    }
    Ok(args)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_call_basic() {
        let (name, args) = parse_call("CALL archive(90)").unwrap();
        assert_eq!(name, "archive");
        assert_eq!(args, vec!["90"]);
    }

    #[test]
    fn parse_call_multiple_args() {
        let (name, args) = parse_call("CALL migrate('users', 100)").unwrap();
        assert_eq!(name, "migrate");
        assert_eq!(args, vec!["'users'", "100"]);
    }

    #[test]
    fn parse_call_no_args() {
        let (name, args) = parse_call("CALL cleanup()").unwrap();
        assert_eq!(name, "cleanup");
        assert!(args.is_empty());
    }

    #[test]
    fn parse_call_nested_parens() {
        let (_, args) = parse_call("CALL p(func(1, 2), 3)").unwrap();
        assert_eq!(args, vec!["func(1, 2)", "3"]);
    }

    #[test]
    fn parse_call_array_and_quoted_parens() {
        let (_, args) = parse_call("CALL p(ARRAY[1, 2], 'a ) b')").unwrap();
        assert_eq!(args, vec!["ARRAY[1, 2]", "'a ) b'"]);
    }

    #[test]
    fn parse_call_with_semicolon() {
        let (name, _) = parse_call("CALL cleanup();").unwrap();
        assert_eq!(name, "cleanup");
    }

    #[test]
    fn parse_call_rejects_trailing_sql_and_empty_args() {
        assert!(parse_call("CALL p(1); DROP TABLE users").is_err());
        assert!(parse_call("CALL p(1) extra").is_err());
        assert!(parse_call("CALL p(1,)").is_err());
        assert!(parse_call("CALL p(, 1)").is_err());
    }
}
