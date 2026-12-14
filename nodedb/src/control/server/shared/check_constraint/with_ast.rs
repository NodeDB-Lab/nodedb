// SPDX-License-Identifier: BUSL-1.1

//! AST extraction helpers for `WITH ... INSERT/UPDATE` statement checks.

use std::collections::HashMap;

use nodedb_sql::parser::normalize::{normalize_object_name_checked, table_name_from_factor};
use nodedb_sql::parser::preprocess::lex::first_sql_word;
use nodedb_sql::parser::statement::parse_sql;
use sqlparser::ast;

use super::statement::parse_sql_literal;

pub(super) fn parse_with_dml_body(sql: &str) -> Option<ast::SetExpr> {
    if !first_sql_word(sql).is_some_and(|w| w.eq_ignore_ascii_case("WITH")) {
        return None;
    }
    let mut stmts = parse_sql(sql).ok()?;
    if stmts.len() != 1 {
        return None;
    }
    match stmts.pop()? {
        ast::Statement::Query(query) => Some(*query.body),
        _ => None,
    }
}

pub(super) fn extract_with_collection(sql: &str) -> Option<(String, bool)> {
    match parse_with_dml_body(sql)? {
        ast::SetExpr::Insert(ast::Statement::Insert(insert)) => match &insert.table {
            ast::TableObject::TableName(name) => {
                normalize_object_name_checked(name).ok().map(|n| (n, true))
            }
            _ => None,
        },
        ast::SetExpr::Update(ast::Statement::Update(update)) => {
            table_name_from_factor(&update.table.relation)
                .ok()
                .flatten()
                .map(|(n, _)| (n, false))
        }
        _ => None,
    }
}

/// The column/value pairs of every `VALUES` row of a `WITH ... INSERT`.
pub(super) fn extract_with_insert_rows(
    sql: &str,
) -> Option<Vec<HashMap<String, nodedb_types::Value>>> {
    let ast::SetExpr::Insert(inner) = parse_with_dml_body(sql)? else {
        return None;
    };
    let ast::Statement::Insert(insert) = inner else {
        return None;
    };
    let mut rows = Vec::new();
    if let Some(source) = &insert.source
        && let ast::SetExpr::Values(values) = source.body.as_ref()
    {
        for row in &values.rows {
            let mut fields = HashMap::new();
            for (i, col) in insert.columns.iter().enumerate() {
                if let Some(expr) = row.get(i)
                    && let Some(ident) = col.0.last().and_then(|part| part.as_ident())
                {
                    fields.insert(
                        ident.value.to_lowercase(),
                        parse_sql_literal(&expr.to_string()),
                    );
                }
            }
            rows.push(fields);
        }
    }
    Some(rows)
}

pub(super) fn extract_with_update_fields(
    sql: &str,
) -> Option<HashMap<String, nodedb_types::Value>> {
    let ast::SetExpr::Update(inner) = parse_with_dml_body(sql)? else {
        return None;
    };
    let ast::Statement::Update(update) = inner else {
        return None;
    };
    let mut fields = HashMap::new();
    for assignment in &update.assignments {
        if let ast::AssignmentTarget::ColumnName(name) = &assignment.target
            && let Some(col) = name.0.last().and_then(|part| part.as_ident())
        {
            fields.insert(
                col.value.to_lowercase(),
                parse_sql_literal(&assignment.value.to_string()),
            );
        }
    }
    Some(fields)
}

pub(super) fn extract_with_where_id(sql: &str) -> Option<Option<String>> {
    let ast::SetExpr::Update(inner) = parse_with_dml_body(sql)? else {
        return None;
    };
    let ast::Statement::Update(update) = inner else {
        return None;
    };
    let target_ref = table_name_from_factor(&update.table.relation)
        .ok()
        .flatten()
        .map(|(name, alias)| alias.unwrap_or(name));
    Some(
        update
            .selection
            .as_ref()
            .and_then(|expr| extract_where_id_from_expr(expr, target_ref.as_deref())),
    )
}

fn expr_is_id_ref(expr: &ast::Expr, target_ref: Option<&str>) -> bool {
    match expr {
        ast::Expr::Identifier(ident) => ident.value.eq_ignore_ascii_case("id"),
        ast::Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
            target_ref.is_some_and(|r| parts[0].value.eq_ignore_ascii_case(r))
                && parts[1].value.eq_ignore_ascii_case("id")
        }
        _ => false,
    }
}

fn expr_scalar_id_literal(expr: &ast::Expr) -> Option<String> {
    match expr {
        ast::Expr::Value(val) => match &val.value {
            ast::Value::SingleQuotedString(s) | ast::Value::DoubleQuotedString(s) => {
                Some(s.clone())
            }
            ast::Value::Number(n, _) => Some(n.clone()),
            _ => None,
        },
        ast::Expr::UnaryOp {
            op: ast::UnaryOperator::Minus,
            expr: inner,
        } => expr_scalar_id_literal(inner).map(|n| format!("-{n}")),
        _ => None,
    }
}

fn extract_where_id_from_expr(expr: &ast::Expr, target_ref: Option<&str>) -> Option<String> {
    match expr {
        ast::Expr::Nested(inner) => extract_where_id_from_expr(inner, target_ref),
        ast::Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::And,
            right,
        } => extract_where_id_from_expr(left, target_ref)
            .or_else(|| extract_where_id_from_expr(right, target_ref)),
        ast::Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::Eq,
            right,
        } => {
            if expr_is_id_ref(left, target_ref) {
                expr_scalar_id_literal(right)
            } else if expr_is_id_ref(right, target_ref) {
                expr_scalar_id_literal(left)
            } else {
                None
            }
        }
        _ => None,
    }
}
