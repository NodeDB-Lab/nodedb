// SPDX-License-Identifier: BUSL-1.1

//! The subquery a `CHECK` accepts: one plain `SELECT` over one relation.

use sqlparser::ast::{Expr, GroupByExpr, Query, Select, SetExpr, TableFactor};

/// The `SELECT` of a supported subquery. The error names the clause no `CHECK`
/// subquery takes.
///
/// The values are a set, so a clause that only orders the rows adds nothing,
/// and a clause that picks some of them has no fixed answer.
pub(super) fn check_subquery_shape(subquery: &Query) -> Result<&Select, String> {
    let SetExpr::Select(select) = subquery.body.as_ref() else {
        return Err("the subquery must be one SELECT, not a set operation or VALUES".into());
    };
    let [from] = select.from.as_slice() else {
        return Err("the subquery must select from exactly one relation".into());
    };
    if !from.joins.is_empty() {
        return Err("the subquery must not join: select from one relation".into());
    }
    if !matches!(from.relation, TableFactor::Table { args: None, .. }) {
        return Err("the subquery must select from a named collection".into());
    }
    if select.having.is_some() || groups(&select.group_by) || select.distinct.is_some() {
        return Err("the subquery must not use GROUP BY, HAVING or DISTINCT".into());
    }
    // Whatever clause is left shows as text the plain form does not hold.
    let plain = plain_form(select);
    let written = subquery.to_string();
    if written != plain {
        return Err(format!(
            "the subquery '{written}' holds a clause other than SELECT, FROM and WHERE"
        ));
    }
    Ok(select)
}

fn groups(group_by: &GroupByExpr) -> bool {
    match group_by {
        GroupByExpr::All(_) => true,
        GroupByExpr::Expressions(expressions, modifiers) => {
            !expressions.is_empty() || !modifiers.is_empty()
        }
    }
}

/// `select` as text with its list, its one relation and its `WHERE` alone.
fn plain_form(select: &Select) -> String {
    let list: Vec<String> = select.projection.iter().map(ToString::to_string).collect();
    let mut from = String::new();
    if let Some(table) = select.from.first()
        && let TableFactor::Table { name, alias, .. } = &table.relation
    {
        from = name.to_string();
        if let Some(alias) = alias {
            from.push_str(&format!(" {alias}"));
        }
    }
    let mut sql = format!("SELECT {} FROM {from}", list.join(", "));
    if let Some(filter) = &select.selection {
        sql.push_str(&format!(" WHERE {filter}"));
    }
    sql
}

pub(super) fn strip_nested(mut expr: &Expr) -> &Expr {
    while let Expr::Nested(inner) = expr {
        expr = inner;
    }
    expr
}
