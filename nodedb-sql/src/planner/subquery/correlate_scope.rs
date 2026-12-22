// SPDX-License-Identifier: Apache-2.0

//! The walk that finds which query a column reference belongs to, through
//! nested subqueries and their own `FROM` scopes.

use std::ops::ControlFlow;

use sqlparser::ast::{self, Visitor};

use crate::parser::normalize::normalize_ident;
use crate::resolver::columns::TableScope;

use super::correlate::{Side, classify};

struct NestedScope {
    refs: Vec<String>,
    has_from: bool,
}

pub(super) struct SideFinder<'a> {
    inner: &'a TableScope,
    outer: &'a TableScope,
    matches: fn(&Side) -> bool,
    nested_scopes: Vec<NestedScope>,
}

impl<'a> SideFinder<'a> {
    pub(super) fn new(
        inner: &'a TableScope,
        outer: &'a TableScope,
        matches: fn(&Side) -> bool,
    ) -> Self {
        Self {
            inner,
            outer,
            matches,
            nested_scopes: Vec::new(),
        }
    }
}

impl Visitor for SideFinder<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &ast::Query) -> ControlFlow<()> {
        let mut scope = NestedScope {
            refs: Vec::new(),
            has_from: false,
        };
        collect_set_expr_scope(query.body.as_ref(), &mut scope);
        self.nested_scopes.push(scope);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &ast::Query) -> ControlFlow<()> {
        self.nested_scopes.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &ast::Expr) -> ControlFlow<()> {
        match expr {
            ast::Expr::Identifier(_) if self.nested_scopes.iter().any(|s| s.has_from) => {
                return ControlFlow::Continue(());
            }
            ast::Expr::CompoundIdentifier(parts)
                if parts.len() == 2
                    && self
                        .nested_scopes
                        .iter()
                        .any(|s| s.refs.contains(&normalize_ident(&parts[0]))) =>
            {
                return ControlFlow::Continue(());
            }
            _ => {}
        }
        if (self.matches)(&classify(expr, self.inner, self.outer)) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }
}

fn collect_set_expr_scope(set_expr: &ast::SetExpr, scope: &mut NestedScope) {
    match set_expr {
        ast::SetExpr::Select(select) => {
            if !select.from.is_empty() {
                scope.has_from = true;
            }
            for twj in &select.from {
                collect_factor_refs(&twj.relation, &mut scope.refs);
                for join in &twj.joins {
                    collect_factor_refs(&join.relation, &mut scope.refs);
                }
            }
        }
        ast::SetExpr::SetOperation { left, right, .. } => {
            collect_set_expr_scope(left, scope);
            collect_set_expr_scope(right, scope);
        }
        _ => {}
    }
}

fn collect_factor_refs(factor: &ast::TableFactor, out: &mut Vec<String>) {
    match factor {
        ast::TableFactor::Table { name, alias, .. } => {
            if let Some(alias) = alias {
                out.push(normalize_ident(&alias.name));
            } else if let Some(last) = name.0.last().and_then(|part| part.as_ident()) {
                out.push(normalize_ident(last));
            }
        }
        ast::TableFactor::Derived {
            alias: Some(alias), ..
        } => {
            out.push(normalize_ident(&alias.name));
        }
        ast::TableFactor::NestedJoin {
            table_with_joins,
            alias,
        } => {
            if let Some(alias) = alias {
                out.push(normalize_ident(&alias.name));
            }
            collect_factor_refs(&table_with_joins.relation, out);
            for join in &table_with_joins.joins {
                collect_factor_refs(&join.relation, out);
            }
        }
        _ => {}
    }
}
