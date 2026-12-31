// SPDX-License-Identifier: Apache-2.0

//! SQL parsing via sqlparser-rs.

use std::ops::ControlFlow;

use sqlparser::ast::{Select, Statement, Value, Visit, VisitMut, Visitor, VisitorMut};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;

use crate::error::{Result, SqlError};

struct TopFinder;

impl Visitor for TopFinder {
    type Break = ();

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<Self::Break> {
        if select.top.is_some() {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }
}

/// Parse a SQL string into one or more statements.
pub fn parse_sql(sql: &str) -> Result<Vec<Statement>> {
    let normalized = super::pg16_literals::normalize_sql_for_parser(sql)?;
    let dialect = PostgreSqlDialect {};
    let mut statements = Parser::parse_sql(&dialect, &normalized)?;
    if statements.is_empty() {
        return Err(SqlError::Parse {
            detail: "empty SQL statement".into(),
        });
    }
    for stmt in &statements {
        if stmt.visit(&mut TopFinder).is_break() {
            return Err(SqlError::FeatureNotSupported {
                detail: "SELECT TOP is not supported; use LIMIT n or FETCH FIRST n ROWS ONLY"
                    .into(),
            });
        }
    }
    let _ = VisitMut::visit(&mut statements, &mut PlainStrings);
    Ok(statements)
}

/// `value` as a plain string constant when it is one in another spelling:
/// `E'a\nb'`, `$$it's$$`, `U&'\0041'` and `N'a'` each name a text. The parser
/// has already read their escapes.
pub(crate) fn plain_string(value: &Value) -> Option<Value> {
    match value {
        Value::EscapedStringLiteral(text)
        | Value::UnicodeStringLiteral(text)
        | Value::NationalStringLiteral(text) => Some(Value::SingleQuotedString(text.clone())),
        Value::DollarQuotedString(quoted) => Some(Value::SingleQuotedString(quoted.value.clone())),
        _ => None,
    }
}

/// Writes each string constant of a statement as a plain one, so every reader
/// of the syntax tree meets one form.
struct PlainStrings;

impl VisitorMut for PlainStrings {
    type Break = ();

    fn pre_visit_value(&mut self, value: &mut sqlparser::ast::ValueWithSpan) -> ControlFlow<()> {
        if let Some(plain) = plain_string(&value.value) {
            value.value = plain;
        }
        ControlFlow::Continue(())
    }
}

/// Classify a parsed statement for routing.
#[derive(Debug)]
pub enum StatementKind<'a> {
    Select(&'a sqlparser::ast::Query),
    Insert(&'a sqlparser::ast::Insert),
    Update(&'a sqlparser::ast::Statement),
    Delete(&'a sqlparser::ast::Statement),
    Truncate(&'a sqlparser::ast::Statement),
    Merge(&'a sqlparser::ast::Statement),
    CreateIndex(&'a sqlparser::ast::CreateIndex),
    DropIndex(&'a sqlparser::ast::Statement),
    Other,
}

/// Classify a parsed statement.
pub fn classify(stmt: &Statement) -> StatementKind<'_> {
    match stmt {
        Statement::Query(q) => StatementKind::Select(q),
        Statement::Insert(ins) => StatementKind::Insert(ins),
        Statement::Update(_) => StatementKind::Update(stmt),
        Statement::Delete(_) => StatementKind::Delete(stmt),
        Statement::Truncate(_) => StatementKind::Truncate(stmt),
        Statement::Merge(_) => StatementKind::Merge(stmt),
        Statement::CreateIndex(ci) => StatementKind::CreateIndex(ci),
        Statement::Drop {
            object_type: sqlparser::ast::ObjectType::Index,
            ..
        } => StatementKind::DropIndex(stmt),
        _ => StatementKind::Other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn select_top_is_refused_at_any_depth() {
        for sql in [
            "SELECT TOP 5 * FROM t",
            "SELECT TOP (5) id FROM t",
            "SELECT TOP 10 PERCENT id FROM t",
            "SELECT * FROM (SELECT TOP 2 id FROM t) sub",
            "WITH c AS (SELECT TOP 1 id FROM t) SELECT * FROM c",
            "SELECT id FROM t WHERE id IN (SELECT TOP 1 id FROM t)",
            "SELECT id FROM t UNION ALL SELECT TOP 1 id FROM t",
        ] {
            let err = parse_sql(sql).expect_err(sql);
            assert!(
                matches!(err, SqlError::FeatureNotSupported { ref detail } if detail.contains("LIMIT") && detail.contains("FETCH FIRST")),
                "{sql}: got {err:?}"
            );
        }
    }

    #[test]
    fn column_named_top_and_topk_are_allowed() {
        for sql in [
            "SELECT \"top\" FROM t",
            "SELECT t.top FROM t",
            "SELECT id AS top FROM t",
            "SELECT TOPK(idx, 5)",
        ] {
            parse_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        }
    }

    #[test]
    fn every_string_spelling_parses_to_a_plain_string() {
        for (sql, text) in [
            (r"SELECT E'a\nb\\c'", "a\nb\\c"),
            (r"SELECT E'it\'s'", "it's"),
            (r"SELECT E'\ud83d\ude00'", "😀"),
            ("SELECT E'\\ud83d'\n'\\ude00'", "😀"),
            ("SELECT $$it's$$", "it's"),
            ("SELECT $tag$a$$b$tag$", "a$$b"),
            (r"SELECT U&'\0041'", "A"),
            ("SELECT N'a'", "a"),
            (r"SELECT 'a\nb'", r"a\nb"),
        ] {
            let statements = parse_sql(sql).expect(sql);
            let mut found = Vec::new();
            let _ = sqlparser::ast::visit_expressions(&statements, |expr| {
                if let sqlparser::ast::Expr::Value(value) = expr {
                    found.push(value.value.clone());
                }
                ControlFlow::<()>::Continue(())
            });
            assert_eq!(found, [Value::SingleQuotedString(text.into())], "{sql}");
        }
    }
}
