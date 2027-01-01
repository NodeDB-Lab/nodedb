// SPDX-License-Identifier: Apache-2.0

//! GROUP BY key conversion and output naming.
//!
//! Two concerns live here: turning a parsed GROUP BY clause into grouping key
//! expressions (including resolving a key written as a SELECT-list output
//! alias), and deriving the output column name each key is emitted under.

use sqlparser::ast::{self, GroupByExpr};

use crate::error::Result;
use crate::parser::normalize::normalize_ident;
use crate::planner::agg_naming::group_key_row_name;
use crate::planner::group_key_bind::GroupKeyColumns;
use crate::resolver::ColumnScope;
use crate::resolver::columns::TableScope;
use crate::resolver::expr::convert_expr;
use crate::types::{ColumnInfo, SqlExpr};

/// Convert GROUP BY clause to SqlExpr list.
pub fn convert_group_by(group_by: &GroupByExpr, scope: &TableScope) -> Result<Vec<SqlExpr>> {
    convert_group_by_with_projection(group_by, &[], &[], scope)
}

/// Convert a GROUP BY clause, resolving SELECT-list output aliases.
///
/// `GROUP BY k` may name an output column declared in the SELECT list
/// (`SELECT 10 / denom AS k ... GROUP BY k`) — PostgreSQL resolves it to that
/// expression. Left unresolved, the key builder looks for a stored field named
/// `k`, finds none in any row, and buckets every row under one null key: the
/// query reports a single global total where the client asked for one row per
/// computed group.
///
/// PostgreSQL's precedence applies: a name that matches an actual input column
/// refers to that column, not to the output alias. `table_columns` carries the
/// declared columns when the collection has a schema; a schemaless collection
/// passes an empty slice, where any alias match is the only interpretation
/// available.
pub fn convert_group_by_with_projection(
    group_by: &GroupByExpr,
    projection: &[ast::SelectItem],
    table_columns: &[ColumnInfo],
    scope: &TableScope,
) -> Result<Vec<SqlExpr>> {
    // A key written as an output alias is substituted for its SELECT-list
    // expression above, so only the remaining names need the alias widening.
    // `SELECT col AS col` names the column itself, so that alias is left out:
    // the key resolves to the column and, over a join, to its owning side.
    let key_scope = scope.with_output_names(
        crate::planner::select::select_output_aliases(projection)
            .into_iter()
            .filter(|alias| {
                !is_self_alias(projection, alias) && !names_aggregate(projection, alias)
            }),
    );
    let key_scope = ColumnScope::Relations(&key_scope);
    match group_by {
        // The SELECT planner rewrites `GROUP BY ALL` to the keys it names
        // before any clause plans. An unexpanded one names no key list.
        GroupByExpr::All(_) => Err(crate::error::SqlError::Unsupported {
            detail: "GROUP BY ALL reached key conversion without its SELECT-list keys; \
                     list the grouping expressions"
                .into(),
        }),
        GroupByExpr::Expressions(exprs, _) => exprs
            .iter()
            .map(|e| {
                reject_ordinal_out_of_range(e, projection)?;
                match resolve_output_alias(e, projection, table_columns) {
                    Some(aliased) => convert_expr(aliased, &key_scope),
                    None => convert_expr(e, &key_scope),
                }
            })
            .collect(),
    }
}

fn is_aggregate(expr: &ast::Expr) -> bool {
    crate::aggregate_walk::contains_aggregate(
        expr,
        &crate::functions::registry::FunctionRegistry::new(),
    )
}

/// Whether `alias` names a SELECT item that evaluates an aggregate.
fn names_aggregate(projection: &[ast::SelectItem], alias: &str) -> bool {
    projection.iter().any(|item| {
        matches!(item, ast::SelectItem::ExprWithAlias { expr, alias: name }
            if normalize_ident(name) == alias && is_aggregate(expr))
    })
}

/// Whether `alias` is the output name of a SELECT item `col AS col` that
/// projects the column of the same name, bare or qualified.
fn is_self_alias(projection: &[ast::SelectItem], alias: &str) -> bool {
    projection.iter().any(|item| match item {
        ast::SelectItem::ExprWithAlias { expr, alias: name } => {
            normalize_ident(name) == alias && expr_column_name(expr).is_some_and(|c| c == alias)
        }
        ast::SelectItem::UnnamedExpr(_)
        | ast::SelectItem::ExprWithAliases { .. }
        | ast::SelectItem::QualifiedWildcard(..)
        | ast::SelectItem::Wildcard(_) => false,
    })
}

/// Refuse `GROUP BY n` when the SELECT list has no `n`-th expression, as
/// PostgreSQL does, with SQLSTATE `42P10`. An integer key is never a
/// constant group.
///
/// A projection-less call (`convert_group_by`) has no SELECT list to check
/// against and leaves the key as written.
fn reject_ordinal_out_of_range(expr: &ast::Expr, projection: &[ast::SelectItem]) -> Result<()> {
    if projection.is_empty() {
        return Ok(());
    }
    let ast::Expr::Value(v) = expr else {
        return Ok(());
    };
    let ast::Value::Number(n, _) = &v.value else {
        return Ok(());
    };
    let in_range = n
        .parse::<usize>()
        .is_ok_and(|position| position >= 1 && position <= projection.len());
    if in_range {
        return Ok(());
    }
    Err(crate::error::SqlError::InvalidColumnReference {
        detail: format!("GROUP BY position {n} is not in select list"),
        secondary: None,
    })
}

/// The SELECT-list expression a bare GROUP BY identifier refers to, if the
/// identifier names an output alias rather than an input column.
fn resolve_output_alias<'a>(
    expr: &ast::Expr,
    projection: &'a [ast::SelectItem],
    table_columns: &[ColumnInfo],
) -> Option<&'a ast::Expr> {
    // `GROUP BY 2` names the second SELECT-list expression.
    if let ast::Expr::Value(v) = expr
        && let ast::Value::Number(n, _) = &v.value
        && let Ok(position) = n.parse::<usize>()
        && position >= 1
    {
        return match projection.get(position - 1) {
            Some(
                ast::SelectItem::UnnamedExpr(e) | ast::SelectItem::ExprWithAlias { expr: e, .. },
            ) => Some(e),
            Some(_) | None => None,
        };
    }
    let ast::Expr::Identifier(ident) = expr else {
        return None;
    };
    let needle = normalize_ident(ident);

    // An input column of the same name wins over the output alias.
    if table_columns.iter().any(|c| c.name == needle) {
        return None;
    }

    projection.iter().find_map(|item| match item {
        ast::SelectItem::ExprWithAlias { expr, alias }
            if normalize_ident(alias) == needle
                // An aggregate is no group key, so the name is a column of
                // the input, declared or not.
                && !is_aggregate(expr)
                // `SELECT col AS col` resolves to itself; leaving it alone
                // keeps the key a plain column reference.
                && !matches!(expr, ast::Expr::Identifier(i) if normalize_ident(i) == needle) =>
        {
            Some(expr)
        }
        _ => None,
    })
}

/// Derive the SELECT-list output alias for each GROUP BY key by correlating
/// each key with the projection item that produces it. Returns a `Vec`
/// parallel to `group_by`: `Some(alias)` when a projection item explicitly
/// aliases that key, otherwise `None` (the output column name falls back to
/// the key's own name).
///
/// A column key matches an aliased item that references the same column
/// (`SELECT k AS label ... GROUP BY k`). A computed key matches an aliased
/// item whose expression converts to the same key
/// (`SELECT time_bucket('1 hour', ts) AS b ... GROUP BY b`).
pub fn group_by_output_aliases(
    projection: &[ast::SelectItem],
    group_by: &[SqlExpr],
    scope: &TableScope,
) -> Vec<Option<String>> {
    let keys = GroupKeyColumns::new(group_by, scope);
    group_by
        .iter()
        .enumerate()
        .map(|(index, key)| {
            let row_name = group_key_row_name(group_by, index);
            let computed = !matches!(key, SqlExpr::Column { name, .. } if *name == row_name);
            projection_alias_for_key(projection, &keys, index, computed)
        })
        .collect()
}

/// The explicit alias of the projection item whose expression equals the
/// GROUP BY key at `index`. A column the row does not hold under its own name
/// (`computed`) takes that name as its alias: a coalesced `USING` key, or a
/// key whose name another relation's key shares.
fn projection_alias_for_key(
    projection: &[ast::SelectItem],
    keys: &GroupKeyColumns<'_>,
    index: usize,
    computed: bool,
) -> Option<String> {
    projection.iter().find_map(|item| match item {
        ast::SelectItem::ExprWithAlias { expr, alias } if keys.is_key(expr, index) => {
            Some(normalize_ident(alias))
        }
        ast::SelectItem::UnnamedExpr(expr) if computed && keys.is_key(expr, index) => {
            expr_column_name(expr)
        }
        ast::SelectItem::ExprWithAlias { .. }
        | ast::SelectItem::UnnamedExpr(_)
        | ast::SelectItem::ExprWithAliases { .. }
        | ast::SelectItem::QualifiedWildcard(..)
        | ast::SelectItem::Wildcard(_) => None,
    })
}

/// The bare column name of a GROUP BY key, when the key is a column reference.
pub fn key_column_name(key: &SqlExpr) -> Option<&str> {
    match key {
        SqlExpr::Column { name, .. } => Some(name.as_str()),
        _ => None,
    }
}

/// The bare column name referenced by an `ast::Expr`, when it is a simple or
/// compound identifier; `None` for any other expression shape.
pub fn expr_column_name(expr: &ast::Expr) -> Option<String> {
    match expr {
        ast::Expr::Identifier(ident) => Some(normalize_ident(ident)),
        ast::Expr::CompoundIdentifier(parts) => parts.last().map(normalize_ident),
        _ => None,
    }
}
