// SPDX-License-Identifier: Apache-2.0

//! GROUP BY keys inside clauses read over finalized group rows.
//!
//! The SELECT list, HAVING, ORDER BY and DISTINCT ON of a grouped query run
//! over finalized group rows. A group row carries a computed GROUP BY key
//! (`lower(t)`) under its `group_{index}` row name. It carries none of the
//! input columns the key reads. So each sub-expression equal to a computed
//! key reads the key's row column. Evaluated as written, it reads NULL from
//! the group row.
//!
//! A column that is neither a GROUP BY key nor inside an aggregate has no
//! value per group. PostgreSQL refuses it with SQLSTATE `42803`.

use std::ops::ControlFlow;

use nodedb_query::working_field::is_working_field;
use sqlparser::ast::{self, Visit, VisitMut, Visitor, VisitorMut};

use crate::error::{Result, SqlError};
use crate::parser::normalize::normalize_ident;
use crate::planner::agg_naming::group_key_row_name;
use crate::planner::ast_helpers::single_table_qualifiers;
use crate::planner::column_qualifiers::unqualify_columns;
use crate::resolver::ColumnScope;
use crate::resolver::columns::{BareColumn, TableScope};
use crate::resolver::expr::convert_expr;
use crate::types::SqlExpr;

/// The row name of each GROUP BY key that is not read by its column name, in
/// key order.
pub(crate) fn computed_key_row_names(group_by: &[SqlExpr]) -> Vec<String> {
    (0..group_by.len())
        .filter_map(|index| computed_row_name(group_by, index))
        .collect()
}

/// The row name of the GROUP BY key at `index`. `None` for a column key the
/// row holds under its own name, which a clause reads as the column itself.
fn computed_row_name(group_by: &[SqlExpr], index: usize) -> Option<String> {
    let row_name = group_key_row_name(group_by, index);
    match group_by.get(index) {
        Some(SqlExpr::Column { name, .. }) if *name == row_name => None,
        _ => Some(row_name),
    }
}

/// The GROUP BY keys of one grouped query, matched against SELECT-list
/// items and the sub-expressions of a clause over its group rows.
///
/// This is the one key-matching rule of a grouped query. The SELECT list,
/// HAVING, ORDER BY, DISTINCT ON, grouped scalars and `GROUPING(...)` all
/// match through it.
pub(crate) struct GroupKeyColumns<'a> {
    /// Each key in key order.
    keys: Vec<KeyForm>,
    /// The scope a clause expression converts in to compare with the keys.
    key_scope: &'a TableScope,
}

/// One GROUP BY key in comparison form.
struct KeyForm {
    /// The key's comparison rendering.
    rendering: String,
    /// The row name of a computed key. `None` for a column key, which a
    /// clause reads as the column itself.
    computed_row_name: Option<String>,
}

impl<'a> GroupKeyColumns<'a> {
    /// The keys of `group_by`.
    ///
    /// `key_scope` converts a clause expression in the naming the GROUP BY
    /// keys carry. A clause expression and a key compare equal when their
    /// conversions match. Identifier case is normalized by the conversion.
    /// Over one relation, a column qualifier is ignored.
    pub(crate) fn new(group_by: &[SqlExpr], key_scope: &'a TableScope) -> Self {
        let keys = group_by
            .iter()
            .enumerate()
            .map(|(index, key)| KeyForm {
                rendering: render(key.clone(), key_scope),
                computed_row_name: computed_row_name(group_by, index),
            })
            .collect();
        Self { keys, key_scope }
    }

    /// `expr` with each sub-expression equal to a computed key replaced by a
    /// reference to the key's row column.
    ///
    /// The outermost match wins, so `length(lower(t))` under the key
    /// `length(lower(t))` reads that key, and under the key `lower(t)` reads
    /// `length(group_0)`. A subquery resolves its own names and stays as
    /// written.
    pub(crate) fn bind(&self, expr: &ast::Expr) -> ast::Expr {
        let mut bound = expr.clone();
        if self.keys.iter().all(|key| key.computed_row_name.is_none()) {
            return bound;
        }
        let mut binder = KeyBinder {
            keys: self,
            query_depth: 0,
        };
        let _ = VisitMut::visit(&mut bound, &mut binder);
        bound
    }

    /// The index of the first key `expr` equals as a whole.
    pub(crate) fn key_index(&self, expr: &ast::Expr) -> Option<usize> {
        let rendered = self.rendering_of(expr)?;
        self.keys.iter().position(|key| key.rendering == rendered)
    }

    /// Whether `expr` equals the key at `index` as a whole.
    pub(crate) fn is_key(&self, expr: &ast::Expr, index: usize) -> bool {
        match (self.keys.get(index), self.rendering_of(expr)) {
            (Some(key), Some(rendered)) => key.rendering == rendered,
            (None, _) | (_, None) => false,
        }
    }

    /// The row name of the computed key `expr` equals.
    fn row_name_of(&self, expr: &ast::Expr) -> Option<&str> {
        let rendered = self.rendering_of(expr)?;
        self.keys
            .iter()
            .find(|key| key.computed_row_name.is_some() && key.rendering == rendered)
            .and_then(|key| key.computed_row_name.as_deref())
    }

    /// The comparison rendering of `expr`.
    ///
    /// An expression that does not convert names no key. The clause's own
    /// conversion reports its error.
    fn rendering_of(&self, expr: &ast::Expr) -> Option<String> {
        let converted = convert_expr(expr, &ColumnScope::Relations(self.key_scope)).ok()?;
        Some(render(converted, self.key_scope))
    }
}

/// The comparison form of `expr`.
///
/// `SqlExpr` has no `PartialEq` (it can carry a subquery plan), so keys
/// compare by their `Debug` rendering. Over one relation, a column names the
/// same field with or without its qualifier, so the qualifier is dropped.
fn render(mut expr: SqlExpr, scope: &TableScope) -> String {
    if let Some(table) = scope.single_table() {
        unqualify_columns(&mut expr, &single_table_qualifiers(table));
    }
    format!("{expr:?}")
}

/// Replaces each sub-expression equal to a computed key, outside any
/// subquery, with the key's row column.
struct KeyBinder<'k, 'a> {
    keys: &'k GroupKeyColumns<'a>,
    /// How many subqueries enclose the expression being visited.
    query_depth: usize,
}

impl VisitorMut for KeyBinder<'_, '_> {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &mut ast::Query) -> ControlFlow<Self::Break> {
        self.query_depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut ast::Query) -> ControlFlow<Self::Break> {
        self.query_depth -= 1;
        ControlFlow::Continue(())
    }

    /// The walk visits the children of the replacement, an identifier, so it
    /// does not descend into the matched key.
    fn pre_visit_expr(&mut self, expr: &mut ast::Expr) -> ControlFlow<Self::Break> {
        if self.query_depth > 0 || !is_key_candidate(expr, self.keys.key_scope) {
            return ControlFlow::Continue(());
        }
        if let Some(name) = self.keys.row_name_of(expr) {
            *expr = ast::Expr::Identifier(ast::Ident::new(name));
        }
        ControlFlow::Continue(())
    }
}

/// Whether `expr` can equal a computed key.
///
/// A literal is never a key, and a bare identifier is one only when
/// `FULL OUTER JOIN ... USING` coalesces it into
/// `COALESCE(left.col, right.col)`. A qualified column is one when another
/// relation's key shares its name.
/// An expression holding a subquery is never converted here: the clause's own
/// conversion plans it.
fn is_key_candidate(expr: &ast::Expr, scope: &TableScope) -> bool {
    match expr {
        ast::Expr::Identifier(ident) => scope
            .using_coalesce_qualifiers(&normalize_ident(ident))
            .is_some(),
        ast::Expr::Value(_) => false,
        _ => !contains_query(expr),
    }
}

/// Whether `expr` holds a subquery at any depth.
fn contains_query(expr: &ast::Expr) -> bool {
    struct QueryFinder;
    impl Visitor for QueryFinder {
        type Break = ();
        fn pre_visit_query(&mut self, _query: &ast::Query) -> ControlFlow<Self::Break> {
            ControlFlow::Break(())
        }
    }
    Visit::visit(expr, &mut QueryFinder).is_break()
}

/// Refuse a column of `expr` that no finalized group row carries.
///
/// `expr` is a clause over the group rows with its aggregates and computed
/// keys bound, converted in `scope`, the naming the GROUP BY keys carry.
/// `readable` holds the bare names a group row carries besides its column
/// keys: each aggregate's key and alias, each computed key's row name, and
/// each SELECT-list alias. A column of an enclosing query and a scalar
/// subquery's working field have one value per group, so they pass.
pub(crate) fn require_grouped_columns(
    expr: &SqlExpr,
    group_by: &[SqlExpr],
    readable: &[String],
    scope: &TableScope,
) -> Result<()> {
    let mut columns = Vec::new();
    collect_columns(expr, &mut columns);
    match columns
        .into_iter()
        .find_map(|(table, name)| ungrouped_column(table, name, group_by, readable, scope))
    {
        Some(column) => Err(SqlError::UngroupedColumn { column }),
        None => Ok(()),
    }
}

/// `table.name` as PostgreSQL names it in a grouping error, when the group
/// rows do not carry it. `None` when they do, or when the column belongs to
/// no relation of `scope`.
fn ungrouped_column(
    table: Option<&str>,
    name: &str,
    group_by: &[SqlExpr],
    readable: &[String],
    scope: &TableScope,
) -> Option<String> {
    if table.is_none() && readable.iter().any(|r| r.as_str() == name) {
        return None;
    }
    if table.is_some_and(is_working_field) {
        return None;
    }
    let single = scope.single_table().map(|t| t.ref_name());
    let table = table.filter(|t| Some(*t) != single);
    let grouped = group_by.iter().any(|key| match key {
        SqlExpr::Column {
            table: key_table,
            name: key_name,
        } => {
            let key_table = key_table.as_deref().filter(|t| Some(*t) != single);
            key_name.as_str() == name
                && match (key_table, table) {
                    (Some(a), Some(b)) => a == b,
                    _ => true,
                }
        }
        _ => false,
    });
    if grouped {
        return None;
    }
    let owner = match table {
        Some(qualifier) => scope.table_by_ref(qualifier)?.ref_name(),
        None => match scope.resolve_bare(name) {
            Ok(BareColumn::Relation(relation)) => relation.ref_name(),
            Ok(BareColumn::Output | BareColumn::Outer) | Err(_) => return None,
        },
    };
    Some(format!("{owner}.{name}"))
}

/// Every column reference of `expr` outside a subquery, as `(table, name)`.
fn collect_columns<'e>(expr: &'e SqlExpr, out: &mut Vec<(Option<&'e str>, &'e str)>) {
    match expr {
        SqlExpr::Column { table, name } => out.push((table.as_deref(), name.as_str())),
        SqlExpr::Literal(_) | SqlExpr::Subquery(_) | SqlExpr::Wildcard => {}
        SqlExpr::BinaryOp { left, right, .. } | SqlExpr::QuantifiedCompare { left, right, .. } => {
            collect_columns(left, out);
            collect_columns(right, out);
        }
        SqlExpr::UnaryOp { expr, .. }
        | SqlExpr::Cast { expr, .. }
        | SqlExpr::IsNull { expr, .. } => collect_columns(expr, out),
        SqlExpr::Function { args, .. } | SqlExpr::ArrayLiteral(args) => {
            for arg in args {
                collect_columns(arg, out);
            }
        }
        SqlExpr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            if let Some(operand) = operand {
                collect_columns(operand, out);
            }
            for (when, then) in when_then {
                collect_columns(when, out);
                collect_columns(then, out);
            }
            if let Some(else_expr) = else_expr {
                collect_columns(else_expr, out);
            }
        }
        SqlExpr::InList { expr, list, .. } => {
            collect_columns(expr, out);
            for item in list {
                collect_columns(item, out);
            }
        }
        SqlExpr::Between {
            expr, low, high, ..
        } => {
            collect_columns(expr, out);
            collect_columns(low, out);
            collect_columns(high, out);
        }
        SqlExpr::Like { expr, pattern, .. } => {
            collect_columns(expr, out);
            collect_columns(pattern, out);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::statement::parse_sql;
    use crate::resolver::columns::test_support::open_scope;

    /// The first SELECT-list expression of `SELECT <expr> FROM c`.
    fn parse_expr(expr: &str) -> ast::Expr {
        let statements = parse_sql(&format!("SELECT {expr} FROM c")).expect("parses");
        let ast::Statement::Query(query) = &statements[0] else {
            panic!("not a query: {expr}");
        };
        let ast::SetExpr::Select(select) = query.body.as_ref() else {
            panic!("not a SELECT: {expr}");
        };
        match &select.projection[0] {
            ast::SelectItem::UnnamedExpr(e) => e.clone(),
            other => panic!("not an expression: {other:?}"),
        }
    }

    fn keys(scope: &TableScope, keys: &[&str]) -> Vec<SqlExpr> {
        keys.iter()
            .map(|k| convert_expr(&parse_expr(k), &ColumnScope::Relations(scope)).expect("key"))
            .collect()
    }

    /// `expr` with the computed keys of `group_by` bound, as SQL text.
    fn bound(group_by: &[&str], expr: &str) -> String {
        let scope = open_scope("c");
        let group_by = keys(&scope, group_by);
        GroupKeyColumns::new(&group_by, &scope)
            .bind(&parse_expr(expr))
            .to_string()
    }

    #[test]
    fn a_whole_expression_reads_its_key() {
        assert_eq!(bound(&["lower(t)"], "lower(t) = 'x'"), "group_0 = 'x'");
    }

    #[test]
    fn a_nested_key_reads_its_key() {
        assert_eq!(
            bound(&["lower(t)"], "lower(t) || 'a' = 'xa'"),
            "group_0 || 'a' = 'xa'"
        );
        assert_eq!(
            bound(&["lower(t)"], "length(lower(t)) > 1"),
            "length(group_0) > 1"
        );
    }

    #[test]
    fn case_and_the_one_relation_qualifier_are_ignored() {
        assert_eq!(bound(&["lower(t)"], "LOWER(c.T) = 'x'"), "group_0 = 'x'");
        assert_eq!(bound(&["lower(c.t)"], "lower(t) = 'x'"), "group_0 = 'x'");
    }

    #[test]
    fn the_outermost_match_wins() {
        assert_eq!(
            bound(&["lower(t)", "length(lower(t))"], "length(lower(t)) > 1"),
            "group_1 > 1"
        );
    }

    #[test]
    fn the_index_counts_column_keys() {
        assert_eq!(bound(&["k", "lower(t)"], "lower(t) = 'x'"), "group_1 = 'x'");
    }

    #[test]
    fn a_column_key_and_an_unrelated_expression_stay() {
        assert_eq!(bound(&["t"], "lower(t) = 'x'"), "lower(t) = 'x'");
        assert_eq!(bound(&["lower(t)"], "upper(t) = 'X'"), "upper(t) = 'X'");
    }

    #[test]
    fn a_subquery_keeps_its_own_names() {
        assert_eq!(
            bound(&["lower(t)"], "lower(t) IN (SELECT lower(t) FROM d)"),
            "group_0 IN (SELECT lower(t) FROM d)"
        );
    }

    /// The grouping check of `expr` over `c` grouped by `group_by`.
    fn check(group_by: &[&str], expr: &str) -> Result<()> {
        let names = vec!["group_0".to_string(), "count(*)".to_string()];
        let scope = open_scope("c").with_output_names(names.iter().cloned());
        let group_by = keys(&scope, group_by);
        let keyed = GroupKeyColumns::new(&group_by, &scope).bind(&parse_expr(expr));
        let converted = convert_expr(&keyed, &ColumnScope::Relations(&scope)).expect("converts");
        require_grouped_columns(&converted, &group_by, &names, &scope)
    }

    #[test]
    fn a_column_inside_a_computed_key_is_ungrouped() {
        assert_eq!(
            check(&["lower(t)"], "t = 'x'"),
            Err(SqlError::UngroupedColumn {
                column: "c.t".into()
            })
        );
        assert_eq!(
            check(&["lower(t)"], "c.t = 'x'"),
            Err(SqlError::UngroupedColumn {
                column: "c.t".into()
            })
        );
    }

    #[test]
    fn grouped_columns_keys_and_aggregates_pass() {
        assert_eq!(check(&["lower(t)"], "lower(t) = 'x'"), Ok(()));
        assert_eq!(check(&["t"], "c.t = 'x'"), Ok(()));
        assert_eq!(check(&["c.t"], "t = 'x'"), Ok(()));
        assert_eq!(check(&["t"], "\"count(*)\" > 1"), Ok(()));
    }
}
