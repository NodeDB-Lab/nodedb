// SPDX-License-Identifier: Apache-2.0

//! The names a LATERAL plan gives the outer columns its inner side reads.
//!
//! The inner side and an outer relation can share a name, so a plain
//! qualifier cannot tell their columns apart. Each outer reference instead
//! takes a marked qualifier, `<mark>.<relation>`. The join binds exactly the
//! marked columns to the outer row, and every other column stays inner.

use core::ops::ControlFlow;

use nodedb_query::working_field::{LATERAL_OUTER_QUALIFIER, lateral_outer_column};
use sqlparser::ast::{self, Visit, Visitor};

use crate::error::Result;
use crate::parser::normalize::normalize_ident;
use crate::resolver::columns::{ResolvedTable, TableScope};

/// The marked qualifier of the outer relation `relation`.
pub(super) fn marked_qualifier(relation: &str) -> String {
    format!("{LATERAL_OUTER_QUALIFIER}.{relation}")
}

/// The outer relation a marked qualifier names. `None` for any other
/// qualifier.
pub(super) fn marked_relation(qualifier: &str) -> Option<&str> {
    lateral_outer_column(qualifier)
}

/// The scope the inner side reads outer relations in: each relation of
/// `outer_names` under its marked qualifier, nested in `outer_scope`. A
/// name `outer_scope` holds no relation for has no columns to read.
pub(super) fn marked_outer_scope(
    outer_scope: &TableScope,
    outer_names: &[&str],
) -> Result<TableScope> {
    let mut scope = TableScope::new();
    for name in outer_names {
        let Some(table) = outer_scope.table_by_ref(name) else {
            continue;
        };
        scope.add(ResolvedTable {
            name: table.name.clone(),
            alias: Some(marked_qualifier(name)),
            info: table.info.clone(),
        })?;
    }
    Ok(scope.nested_in(outer_scope.clone()))
}

/// Whether `expr` reads a marked outer column outside any subquery.
pub(super) fn reads_marked(expr: &ast::Expr) -> bool {
    let mut finder = MarkedFinder::default();
    matches!(expr.visit(&mut finder), ControlFlow::Break(()))
}

#[derive(Default)]
struct MarkedFinder {
    depth: usize,
}

impl Visitor for MarkedFinder {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &ast::Query) -> ControlFlow<()> {
        self.depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &ast::Query) -> ControlFlow<()> {
        self.depth = self.depth.saturating_sub(1);
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &ast::Expr) -> ControlFlow<()> {
        if self.depth == 0
            && let ast::Expr::CompoundIdentifier(parts) = expr
            && let Some(qualifier) = parts.first()
            && marked_relation(&normalize_ident(qualifier)).is_some()
        {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}
