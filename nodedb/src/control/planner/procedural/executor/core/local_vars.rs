// SPDX-License-Identifier: BUSL-1.1

//! Procedural local variables (`DECLARE`, `:=`, `FOR` shadowing) and
//! AST-parsed `SELECT ... INTO [STRICT]` execution.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use sqlparser::ast::{Expr, Query, SetExpr, Statement, With};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, TokenWithSpan, Tokenizer};

use crate::control::planner::procedural::ast::SqlExpr;
use crate::control::planner::procedural::executor::bindings::{RowBindings, binding_sql_literal};
use crate::control::planner::procedural::executor::eval;

use super::StatementExecutor;
use super::sql_literal_concat::fold_literal_string_concat;

/// Parsed `SELECT ... INTO [STRICT]` statement, extracted before variable
/// substitution so bound literal values cannot trigger `INTO` parsing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SelectIntoPlan {
    pub(super) plain_sql: String,
    pub(super) targets: Vec<String>,
    pub(super) strict: bool,
}

/// Restores a shadowed entry in `local_vars` when a `FOR` loop exits.
pub(super) struct ShadowedLocalGuard<'a> {
    local_vars: &'a Arc<Mutex<HashMap<String, nodedb_types::Value>>>,
    key: String,
    prior: Option<nodedb_types::Value>,
}

impl Drop for ShadowedLocalGuard<'_> {
    fn drop(&mut self) {
        let mut guard = self.local_vars.lock().unwrap_or_else(|p| p.into_inner());
        match self.prior.take() {
            Some(value) => {
                guard.insert(self.key.clone(), value);
            }
            None => {
                guard.remove(&self.key);
            }
        }
    }
}

impl<'a> StatementExecutor<'a> {
    /// Merge local variables over `bindings` so SQL substitution sees current
    /// values formatted as typed SQL literals.
    pub(super) fn effective_bindings(&self, bindings: &RowBindings) -> RowBindings {
        let snapshot: Vec<(String, String)> = {
            let guard = self.local_vars.lock().unwrap_or_else(|p| p.into_inner());
            if guard.is_empty() {
                return bindings.clone();
            }
            guard
                .iter()
                .map(|(name, value)| (name.clone(), binding_sql_literal(value)))
                .collect()
        };
        bindings.with_variables(snapshot)
    }

    /// Save and remove `name` from `local_vars` until the guard drops.
    pub(super) fn shadow_local_var(&self, name: &str) -> ShadowedLocalGuard<'_> {
        let key = name.to_lowercase();
        let prior = {
            let mut guard = self.local_vars.lock().unwrap_or_else(|p| p.into_inner());
            guard.remove(&key)
        };
        ShadowedLocalGuard {
            local_vars: &self.local_vars,
            key,
            prior,
        }
    }

    /// Clear any loop-body write to `name` before the next loop iteration binds
    /// the next counter value.
    pub(super) fn clear_local_var(&self, name: &str) {
        let mut guard = self.local_vars.lock().unwrap_or_else(|p| p.into_inner());
        guard.remove(&name.to_lowercase());
    }

    pub(super) async fn execute_declare(
        &self,
        name: &str,
        _data_type: &str,
        default: Option<&SqlExpr>,
        bindings: &RowBindings,
    ) -> crate::Result<()> {
        let value = match default {
            Some(expr) => {
                let effective = self.effective_bindings(bindings);
                let bound = effective.substitute(&expr.sql);
                eval::evaluate_to_value(self.state, self.database_id, self.tenant_id, &bound)
                    .await?
            }
            None => nodedb_types::Value::Null,
        };
        let mut guard = self.local_vars.lock().unwrap_or_else(|p| p.into_inner());
        guard.insert(name.to_lowercase(), value);
        Ok(())
    }

    pub(super) async fn execute_local_assign(
        &self,
        target: &str,
        expr: &SqlExpr,
        bindings: &RowBindings,
    ) -> crate::Result<()> {
        let effective = self.effective_bindings(bindings);
        let bound_expr = effective.substitute(&expr.sql);
        let value =
            eval::evaluate_to_value(self.state, self.database_id, self.tenant_id, &bound_expr)
                .await?;
        self.assign_target_value(&target.to_lowercase(), value);
        Ok(())
    }

    pub(super) async fn execute_select_into(
        &self,
        plan: &SelectIntoPlan,
        bindings: &RowBindings,
    ) -> crate::Result<()> {
        if self.identity.is_internal_service() || self.body.is_some() {
            super::body_statements::require_body_statement(&plan.plain_sql, self.tenant_id)?;
        }
        let effective = self.effective_bindings(bindings);
        let bound_sql = fold_literal_string_concat(&effective.substitute(&plan.plain_sql));
        if self.identity.is_internal_service() || self.body.is_some() {
            super::body_statements::require_body_statement(&bound_sql, self.tenant_id)?;
        }

        let (snapshot, read_txn) = {
            let mut txn = self.txn.lock().await;
            let open = self.open_txn(&mut txn).await?;
            let ctx = open.txn_ctx()?;
            let snap = ctx.txn_snapshot(self.state).await?;
            let tx_id = ctx.sessions.tx_id(ctx.session_id);
            (snap, tx_id)
        };

        let (_columns, rows) =
            crate::control::server::shared::ddl::neutral::materialized_view::execute_select_in_txn_ordered(
                self.state,
                &self.identity,
                self.database_id,
                &bound_sql,
                read_txn,
                snapshot,
            )
            .await
            .map_err(crate::Error::from)?;

        if rows.is_empty() {
            if plan.strict {
                return Err(select_into_strict_no_rows());
            }
            for target in &plan.targets {
                self.assign_target_value(target, nodedb_types::Value::Null);
            }
            return Ok(());
        }
        if plan.strict && rows.len() > 1 {
            return Err(select_into_strict_too_many_rows());
        }

        let first_row = &rows[0];
        if first_row.len() < plan.targets.len() {
            return Err(crate::Error::Ddl(Box::new(
                crate::control::server::shared::ddl::DdlError::new(
                    nodedb_types::error::sqlstate::SYNTAX_ERROR,
                    format!(
                        "SELECT INTO has {} target(s) but query returned {} column(s)",
                        plan.targets.len(),
                        first_row.len()
                    ),
                ),
            )));
        }
        for (target, value) in plan.targets.iter().zip(first_row.iter()) {
            self.assign_target_value(target, value.clone());
        }
        Ok(())
    }

    fn assign_target_value(&self, target: &str, value: nodedb_types::Value) {
        if let Some(field) = target.strip_prefix("new.") {
            let mut guard = self.new_mutations.lock().unwrap_or_else(|p| p.into_inner());
            guard.insert(field.to_string(), value);
            return;
        }
        {
            let mut guard = self.local_vars.lock().unwrap_or_else(|p| p.into_inner());
            guard.insert(target.to_string(), value.clone());
        }
        let mut out_guard = self.out_values.lock().unwrap_or_else(|p| p.into_inner());
        out_guard.insert(target.to_string(), value);
    }
}

/// Parse `sql` for a top-level `SELECT ... INTO [STRICT] <targets> ...`
/// statement, returning `Ok(None)` for statements without `SELECT INTO`.
pub(super) fn parse_select_into(sql: &str) -> crate::Result<Option<SelectIntoPlan>> {
    let dialect = PostgreSqlDialect {};
    let Ok(mut tokens) = Tokenizer::new(&dialect, sql).tokenize_with_location() else {
        return Ok(None);
    };
    if !starts_with_select_or_with(&tokens) {
        return Ok(None);
    }
    let strict = strip_top_level_into_strict(&mut tokens);

    let stmts = if strict {
        Parser::new(&dialect)
            .with_tokens_with_locations(tokens)
            .parse_statements()
            .map_err(|e| crate::Error::PlanError {
                detail: format!("invalid SELECT INTO STRICT statement: {e}"),
            })?
    } else {
        match nodedb_sql::parser::statement::parse_sql(sql) {
            Ok(stmts) => stmts,
            Err(_) => return Ok(None),
        }
    };

    if stmts.len() != 1 {
        let has_into = stmts
            .iter()
            .any(|stmt| matches!(stmt, Statement::Query(q) if query_has_select_into(q)));
        if has_into || strict {
            return Err(crate::Error::BadRequest {
                detail: "multi-statement SELECT INTO is not supported".into(),
            });
        }
        return Ok(None);
    }

    let Statement::Query(mut query) =
        stmts
            .into_iter()
            .next()
            .ok_or_else(|| crate::Error::Internal {
                detail: "missing parsed SELECT statement".into(),
            })?
    else {
        return Ok(None);
    };

    if query.with.as_ref().is_some_and(with_has_select_into) {
        return Err(crate::Error::BadRequest {
            detail: "SELECT INTO is not supported inside WITH CTEs".into(),
        });
    }

    let SetExpr::Select(select) = query.body.as_mut() else {
        if body_has_select_into(&query.body) || strict {
            return Err(crate::Error::BadRequest {
                detail: "SELECT INTO is only supported on top-level SELECT queries".into(),
            });
        }
        return Ok(None);
    };

    let Some(into) = select.into.take() else {
        if strict {
            return Err(crate::Error::PlanError {
                detail: "SELECT INTO STRICT must specify target variable(s)".into(),
            });
        }
        if body_has_select_into(&query.body) {
            return Err(crate::Error::BadRequest {
                detail: "SELECT INTO is not supported inside subqueries".into(),
            });
        }
        return Ok(None);
    };

    if into.temporary || into.unlogged || into.table {
        return Err(crate::Error::PlanError {
            detail: "SELECT INTO TABLE/TEMPORARY/UNLOGGED is not supported in procedural blocks"
                .into(),
        });
    }

    let mut targets = Vec::with_capacity(into.targets.len());
    for target in &into.targets {
        targets.push(extract_target_name(target)?);
    }
    if targets.is_empty() {
        return Err(crate::Error::PlanError {
            detail: "SELECT INTO must specify at least one target variable".into(),
        });
    }

    Ok(Some(SelectIntoPlan {
        plain_sql: query.to_string(),
        targets,
        strict,
    }))
}

fn is_trivia(token: &Token) -> bool {
    matches!(token, Token::Whitespace(_))
}

fn starts_with_select_or_with(tokens: &[TokenWithSpan]) -> bool {
    tokens
        .iter()
        .find(|t| !is_trivia(&t.token))
        .is_some_and(|t| match &t.token {
            Token::Word(w) if w.quote_style.is_none() => {
                matches!(w.keyword, Keyword::SELECT | Keyword::WITH)
            }
            _ => false,
        })
}

fn strip_top_level_into_strict(tokens: &mut Vec<TokenWithSpan>) -> bool {
    let mut depth = 0i32;
    let mut i = 0usize;
    while i < tokens.len() {
        match &tokens[i].token {
            Token::LParen | Token::LBracket | Token::LBrace => depth += 1,
            Token::RParen | Token::RBracket | Token::RBrace => depth = (depth - 1).max(0),
            Token::Word(w)
                if depth == 0 && w.quote_style.is_none() && w.keyword == Keyword::INTO =>
            {
                let mut next = i + 1;
                while next < tokens.len() && is_trivia(&tokens[next].token) {
                    next += 1;
                }
                if let Some(tok) = tokens.get(next)
                    && matches!(
                        &tok.token,
                        Token::Word(sw) if sw.quote_style.is_none() && sw.keyword == Keyword::STRICT
                    )
                {
                    tokens.remove(next);
                    return true;
                }
            }
            _ => {}
        }
        i += 1;
    }
    false
}

fn extract_target_name(expr: &Expr) -> crate::Result<String> {
    match expr {
        Expr::Identifier(ident) => Ok(ident.value.to_lowercase()),
        Expr::CompoundIdentifier(parts)
            if parts.len() == 2 && parts[0].value.eq_ignore_ascii_case("NEW") =>
        {
            Ok(format!("new.{}", parts[1].value.to_lowercase()))
        }
        other => Err(crate::Error::BadRequest {
            detail: format!("SELECT INTO target must be a variable name, got '{other}'"),
        }),
    }
}

fn query_has_select_into(query: &Query) -> bool {
    query.with.as_ref().is_some_and(with_has_select_into) || body_has_select_into(&query.body)
}

fn with_has_select_into(with: &With) -> bool {
    with.cte_tables
        .iter()
        .any(|cte| query_has_select_into(&cte.query))
}

fn body_has_select_into(body: &SetExpr) -> bool {
    match body {
        SetExpr::Select(s) => s.into.is_some(),
        SetExpr::Query(q) => query_has_select_into(q),
        SetExpr::SetOperation { left, right, .. } => {
            body_has_select_into(left) || body_has_select_into(right)
        }
        _ => false,
    }
}

fn select_into_strict_no_rows() -> crate::Error {
    let message = "SELECT INTO STRICT returned no rows";
    crate::Error::Ddl(Box::new(
        crate::control::server::shared::ddl::DdlError::from_public(
            "P0002",
            message,
            &nodedb_types::NodeDbError::from_wire(
                nodedb_types::error::ErrorCode::NOT_FOUND,
                message,
            ),
        ),
    ))
}

fn select_into_strict_too_many_rows() -> crate::Error {
    let message = "SELECT INTO STRICT returned more than one row";
    crate::Error::Ddl(Box::new(
        crate::control::server::shared::ddl::DdlError::from_public(
            "P0003",
            message,
            &nodedb_types::NodeDbError::from_wire(
                nodedb_types::error::ErrorCode::BAD_REQUEST,
                message,
            ),
        ),
    ))
}

#[cfg(test)]
#[path = "local_vars_tests.rs"]
mod tests;
