// SPDX-License-Identifier: BUSL-1.1

//! AST extraction helpers for the enum labels of `WITH ... INSERT/UPDATE`.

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
