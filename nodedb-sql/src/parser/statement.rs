// SPDX-License-Identifier: Apache-2.0

//! SQL parsing via sqlparser-rs.

use std::ops::ControlFlow;

use sqlparser::ast::{Select, Statement, Visit, Visitor};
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
    let dialect = PostgreSqlDialect {};
    let statements = Parser::parse_sql(&dialect, sql)?;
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
    Ok(statements)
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
}
