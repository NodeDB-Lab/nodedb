// SPDX-License-Identifier: Apache-2.0

//! Outer column references inside a LATERAL subquery.
//!
//! Names resolve inner-first, as in PostgreSQL. A qualifier that names the
//! inner relation reads it, even when an outer relation has the same name.
//! A bare name binds to the inner relation when that relation resolves it,
//! else to the one outer relation that resolves it. Each reference that
//! binds to an outer relation takes that relation's marked qualifier, so
//! the plan never confuses it with an inner column.

use core::ops::ControlFlow;

use sqlparser::ast::{self, Expr, Ident, VisitMut, VisitorMut};

use super::outer_ref::marked_qualifier;
use crate::error::{Result, SqlError};
use crate::parser::normalize::normalize_ident;
use crate::planner::select::helpers::unaliased_item_name;
use crate::resolver::columns::TableScope;

/// The relations a LATERAL subquery's names resolve against.
pub(super) struct SubqueryNames<'a> {
    /// The subquery's own relations, not nested in any outer scope.
    pub inner_scope: &'a TableScope,
    /// The name the inner relation goes by inside the subquery.
    pub inner_name: &'a str,
    /// The scope that holds the outer relations under their own names.
    pub outer_scope: &'a TableScope,
    /// The outer relations the subquery reads.
    pub outer_names: &'a [&'a str],
}

/// `subquery` with each outer column reference under its marked qualifier.
///
/// The SELECT list, WHERE and ORDER BY are rewritten. A nested subquery
/// keeps its own scope. An ORDER BY key that is an inner SELECT-list alias
/// keeps naming that entry.
pub(super) fn mark_outer_references(
    subquery: &ast::Query,
    names: &SubqueryNames<'_>,
) -> Result<ast::Query> {
    let mut query = subquery.clone();
    let mut qualifier = OuterQualifier { names, depth: 0 };
    let mut aliases = Vec::new();
    if let ast::SetExpr::Select(select) = query.body.as_mut() {
        for item in &mut select.projection {
            match item {
                ast::SelectItem::UnnamedExpr(expr) => {
                    // An evaluated entry keeps its unaliased display name
                    // (preserving string-literal case) when an outer column
                    // inside it takes its marked qualifier.
                    let written = unaliased_item_name(expr);
                    qualifier.rewrite(expr)?;
                    let renamed = unaliased_item_name(expr) != written;
                    if renamed && !matches!(expr, Expr::CompoundIdentifier(_)) {
                        let named = ast::SelectItem::ExprWithAlias {
                            expr: expr.clone(),
                            alias: Ident::with_quote('"', written),
                        };
                        *item = named;
                    }
                }
                ast::SelectItem::ExprWithAlias { expr, alias } => {
                    aliases.push(normalize_ident(alias));
                    qualifier.rewrite(expr)?;
                }
                ast::SelectItem::ExprWithAliases { expr, aliases: own } => {
                    aliases.extend(own.iter().map(normalize_ident));
                    qualifier.rewrite(expr)?;
                }
                ast::SelectItem::QualifiedWildcard(..) | ast::SelectItem::Wildcard(_) => {}
            }
        }
        if let Some(selection) = &mut select.selection {
            qualifier.rewrite(selection)?;
        }
    }
    if let Some(order_by) = &mut query.order_by
        && let ast::OrderByKind::Expressions(keys) = &mut order_by.kind
    {
        for key in keys {
            let names_alias = matches!(
                &key.expr,
                Expr::Identifier(ident) if aliases.contains(&normalize_ident(ident))
            );
            if !names_alias {
                qualifier.rewrite(&mut key.expr)?;
            }
        }
    }
    Ok(query)
}

/// The rewrite of outer column references in one expression.
struct OuterQualifier<'a> {
    names: &'a SubqueryNames<'a>,
    /// The nesting depth of subqueries inside the expression.
    depth: usize,
}

impl OuterQualifier<'_> {
    fn rewrite(&mut self, expr: &mut Expr) -> Result<()> {
        match expr.visit(self) {
            ControlFlow::Continue(()) => Ok(()),
            ControlFlow::Break(error) => Err(error),
        }
    }

    /// The outer relation a bare `column` binds to. `None` when the inner
    /// relation resolves it, or when no outer relation does.
    ///
    /// A relation that declares the column wins over one that accepts any
    /// name. Two candidates of the same kind make the name ambiguous.
    fn outer_owner(&self, column: &str) -> Result<Option<String>> {
        let names = self.names;
        match names.inner_scope.resolve_bare(column) {
            Ok(_) | Err(SqlError::AmbiguousColumn { .. }) => return Ok(None),
            Err(_) => {}
        }
        let declared: Vec<&str> = names
            .outer_names
            .iter()
            .copied()
            .filter(|&name| {
                names
                    .outer_scope
                    .declared_column(Some(name), column)
                    .is_some()
            })
            .collect();
        let candidates: Vec<&str> = if declared.is_empty() {
            names
                .outer_names
                .iter()
                .copied()
                .filter(|&name| names.outer_scope.relation_resolves(name, column))
                .collect()
        } else {
            declared
        };
        match candidates.as_slice() {
            [] => Ok(None),
            &[name] => Ok(Some(name.to_string())),
            _ => Err(SqlError::AmbiguousColumn {
                column: column.to_string(),
            }),
        }
    }
}

impl VisitorMut for OuterQualifier<'_> {
    type Break = SqlError;

    fn pre_visit_query(&mut self, _query: &mut ast::Query) -> ControlFlow<SqlError> {
        self.depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut ast::Query) -> ControlFlow<SqlError> {
        self.depth = self.depth.saturating_sub(1);
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<SqlError> {
        if self.depth > 0 {
            return ControlFlow::Continue(());
        }
        match expr {
            Expr::Identifier(ident) => {
                let ident = ident.clone();
                match self.outer_owner(&normalize_ident(&ident)) {
                    Ok(Some(owner)) => {
                        *expr = Expr::CompoundIdentifier(vec![marked_ident(&owner), ident]);
                    }
                    Ok(None) => {}
                    Err(error) => return ControlFlow::Break(error),
                }
            }
            // A qualifier that names the inner relation reads it. One that
            // names only an outer relation reads that relation.
            Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
                let qualifier = parts.first().map(normalize_ident);
                if let Some(qualifier) = qualifier
                    && qualifier != self.names.inner_name
                    && self.names.outer_names.contains(&qualifier.as_str())
                    && let Some(first) = parts.first_mut()
                {
                    *first = marked_ident(&qualifier);
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

/// The identifier of the marked qualifier of outer relation `relation`.
fn marked_ident(relation: &str) -> Ident {
    Ident::with_quote('"', marked_qualifier(relation))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::statement::parse_sql;
    use crate::resolver::columns::test_support::open_scope;

    fn query(sql: &str) -> ast::Query {
        let stmts = parse_sql(sql).expect("parse");
        let ast::Statement::Query(q) = &stmts[0] else {
            panic!("expected query: {sql}");
        };
        (**q).clone()
    }

    #[test]
    fn evaluated_entry_preserves_string_literal_case_when_rewritten() {
        let inner = open_scope("items");
        let outer = open_scope("users");
        let outer_names = ["users"];
        let names = SubqueryNames {
            inner_scope: &inner,
            inner_name: "items",
            outer_scope: &outer,
            outer_names: &outer_names,
        };
        let rewritten =
            mark_outer_references(&query("SELECT users.tag || 'AbC' FROM items"), &names)
                .expect("rewrite");
        let ast::SetExpr::Select(select) = rewritten.body.as_ref() else {
            panic!("expected select");
        };
        match &select.projection[0] {
            ast::SelectItem::ExprWithAlias { alias, .. } => {
                assert_eq!(alias.value, "users.tag || 'AbC'");
            }
            other => panic!("expected ExprWithAlias, got {other:?}"),
        }
    }
}
