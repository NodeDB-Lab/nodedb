// SPDX-License-Identifier: Apache-2.0

//! Positional ORDER BY keys: `ORDER BY 2` names the second SELECT item.
//!
//! An integer literal key sorts by the output column at that position, as in
//! PostgreSQL. Each such key is rewritten before the ORDER BY plans: an
//! aliased item becomes its alias, any other item becomes its expression.
//! Every plan then reads the key the way it reads a written one.
//!
//! A `DISTINCT ON` key reads positions the same way: `DISTINCT ON (1)` names
//! the first SELECT item.

use std::borrow::Cow;

use sqlparser::ast;

use crate::error::{Result, SqlError};

/// `order_by` with each positional key replaced by the SELECT item it names.
/// Borrowed unchanged when no key is positional.
///
/// A position past the SELECT list is refused. So is a position at or past
/// a `*`, whose columns the planner does not count here.
pub(in crate::planner::select) fn resolve_order_positions<'a>(
    order_by: Option<&'a ast::OrderBy>,
    items: &[ast::SelectItem],
) -> Result<Option<Cow<'a, ast::OrderBy>>> {
    let Some(order_by) = order_by else {
        return Ok(None);
    };
    let ast::OrderByKind::Expressions(exprs) = &order_by.kind else {
        return Ok(Some(Cow::Borrowed(order_by)));
    };
    if !exprs.iter().any(|o| position_of(&o.expr).is_some()) {
        return Ok(Some(Cow::Borrowed(order_by)));
    }
    let mut resolved = order_by.clone();
    if let ast::OrderByKind::Expressions(exprs) = &mut resolved.kind {
        for key in exprs.iter_mut() {
            if let Some(position) = position_of(&key.expr) {
                key.expr = item_at("ORDER BY", position, items)?;
            }
        }
    }
    Ok(Some(Cow::Owned(resolved)))
}

/// `select` with each positional `DISTINCT ON` key replaced by the SELECT
/// item it names. Borrowed unchanged when no key is positional.
///
/// A position past the SELECT list, or at or past a `*`, is refused.
pub(in crate::planner::select) fn resolve_distinct_on_positions(
    select: &ast::Select,
) -> Result<Cow<'_, ast::Select>> {
    let Some(ast::Distinct::On(keys)) = &select.distinct else {
        return Ok(Cow::Borrowed(select));
    };
    if !keys.iter().any(|key| position_of(key).is_some()) {
        return Ok(Cow::Borrowed(select));
    }
    let keys = keys
        .iter()
        .map(|key| match position_of(key) {
            Some(position) => item_at("DISTINCT ON", position, &select.projection),
            None => Ok(key.clone()),
        })
        .collect::<Result<Vec<_>>>()?;
    let mut resolved = select.clone();
    resolved.distinct = Some(ast::Distinct::On(keys));
    Ok(Cow::Owned(resolved))
}

/// The 1-based position a key names, when it is an integer literal.
fn position_of(expr: &ast::Expr) -> Option<&str> {
    match expr {
        ast::Expr::Value(value) => match &value.value {
            ast::Value::Number(digits, _) => Some(digits.as_str()),
            _ => None,
        },
        _ => None,
    }
}

/// The expression the SELECT item at 1-based `position` stands for.
/// `clause` names the clause the key belongs to.
fn item_at(clause: &str, position: &str, items: &[ast::SelectItem]) -> Result<ast::Expr> {
    let out_of_range = || SqlError::Unsupported {
        detail: format!("{clause} position {position} is not in select list"),
    };
    let index = position
        .parse::<usize>()
        .ok()
        .and_then(|p| p.checked_sub(1))
        .ok_or_else(out_of_range)?;
    for item in items.iter().take(index + 1) {
        if matches!(
            item,
            ast::SelectItem::Wildcard(_) | ast::SelectItem::QualifiedWildcard(..)
        ) {
            return Err(SqlError::Unsupported {
                detail: format!(
                    "{clause} position {position} follows a `*` in the select list; \
                     name the column instead"
                ),
            });
        }
    }
    match items.get(index).ok_or_else(out_of_range)? {
        ast::SelectItem::ExprWithAlias { alias, .. } => Ok(ast::Expr::Identifier(alias.clone())),
        ast::SelectItem::UnnamedExpr(expr) => Ok(expr.clone()),
        ast::SelectItem::ExprWithAliases { .. }
        | ast::SelectItem::Wildcard(_)
        | ast::SelectItem::QualifiedWildcard(..) => Err(out_of_range()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;

    fn query(sql: &str) -> ast::Query {
        match Parser::parse_sql(&GenericDialect {}, sql)
            .expect("parse")
            .remove(0)
        {
            ast::Statement::Query(query) => *query,
            other => panic!("expected a query, got {other:?}"),
        }
    }

    fn select_items(query: &ast::Query) -> &[ast::SelectItem] {
        match query.body.as_ref() {
            ast::SetExpr::Select(select) => &select.projection,
            other => panic!("expected a SELECT, got {other:?}"),
        }
    }

    #[test]
    fn a_position_names_its_item() {
        let q = query("SELECT a % 2 AS parity, count(*) FROM t GROUP BY 1 ORDER BY 2 DESC, 1");
        let resolved = resolve_order_positions(q.order_by.as_ref(), select_items(&q))
            .expect("resolves")
            .expect("order by");
        let ast::OrderByKind::Expressions(exprs) = &resolved.kind else {
            panic!("expected expressions");
        };
        assert_eq!(exprs[0].expr.to_string(), "count(*)");
        assert_eq!(exprs[1].expr.to_string(), "parity");
    }

    #[test]
    fn a_distinct_on_position_names_its_item() {
        let q = query("SELECT DISTINCT ON (2) a, b % 2 AS parity FROM t ORDER BY parity, a");
        let ast::SetExpr::Select(select) = q.body.as_ref() else {
            panic!("expected a SELECT");
        };
        let resolved = resolve_distinct_on_positions(select).expect("resolves");
        let Some(ast::Distinct::On(keys)) = &resolved.distinct else {
            panic!("expected DISTINCT ON");
        };
        assert_eq!(keys[0].to_string(), "parity");
        let past = query("SELECT DISTINCT ON (3) a, b FROM t");
        let ast::SetExpr::Select(select) = past.body.as_ref() else {
            panic!("expected a SELECT");
        };
        assert!(resolve_distinct_on_positions(select).is_err());
    }

    #[test]
    fn a_position_past_the_list_or_a_star_is_refused() {
        for sql in [
            "SELECT a FROM t ORDER BY 2",
            "SELECT *, a FROM t ORDER BY 2",
        ] {
            let q = query(sql);
            assert!(
                resolve_order_positions(q.order_by.as_ref(), select_items(&q)).is_err(),
                "{sql}"
            );
        }
    }
}
