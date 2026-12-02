// SPDX-License-Identifier: Apache-2.0

//! FROM normalisation for a comma LATERAL: `FROM a JOIN b ON ..., LATERAL
//! (SELECT ...) x JOIN c ON ...`.
//!
//! sqlparser gives each comma item its own `TableWithJoins`. When an item
//! after the first holds a LATERAL, the items fold into one join chain. Each
//! later item joins the chain with a cross join, so `FROM a, LATERAL x` plans
//! as `a CROSS JOIN LATERAL x`.
//!
//! A comma binds looser than JOIN. An INNER, LEFT or CROSS join inside a
//! comma item flattens into the chain exactly. A RIGHT or FULL join does
//! not: `a × (l ⟖ c)` differs from `(a × l) ⟖ c`. Such an item joins the
//! chain as one nested join instead.
//!
//! Flattening drops the scope of each comma item, so the normaliser checks
//! the references PostgreSQL refuses first.

use core::ops::ControlFlow;
use std::collections::HashSet;

use sqlparser::ast::{self, Select, Visit, Visitor};

use crate::error::{Result, SqlError};
use crate::parser::normalize::normalize_ident;
use crate::planner::lateral::subquery::is_lateral_derived;
use crate::resolver::columns::TableScope;
use crate::resolver::derived::factor_reference_name;

/// `select` with its FROM items folded into one join chain, or `None` when
/// no comma item after the first holds a LATERAL. A FROM of several items
/// with no such LATERAL keeps its own planning path.
///
/// `scope` holds every relation of the FROM clause. The reference checks
/// read it to find which relation a bare ON column names.
pub(super) fn normalise_lateral_from(
    select: &Select,
    scope: &TableScope,
) -> Result<Option<Select>> {
    let Some((first, rest)) = select.from.split_first() else {
        return Ok(None);
    };
    if !rest.iter().any(holds_lateral) {
        return Ok(None);
    }
    let item_names: Vec<HashSet<String>> = select.from.iter().map(item_relation_names).collect();
    for (index, item) in select.from.iter().enumerate() {
        check_item_references(item, index, &item_names, scope)?;
    }

    let mut joins = first.joins.clone();
    for item in rest {
        if holds_right_or_full(item) {
            joins.push(cross_join(ast::TableFactor::NestedJoin {
                table_with_joins: Box::new(item.clone()),
                alias: None,
            }));
        } else {
            joins.push(cross_join(item.relation.clone()));
            joins.extend(item.joins.iter().cloned());
        }
    }
    let mut folded = select.clone();
    folded.from = vec![ast::TableWithJoins {
        relation: first.relation.clone(),
        joins,
    }];
    Ok(Some(folded))
}

/// A cross join of `relation`, the join a comma spells.
fn cross_join(relation: ast::TableFactor) -> ast::Join {
    ast::Join {
        relation,
        global: false,
        join_operator: ast::JoinOperator::CrossJoin(ast::JoinConstraint::None),
    }
}

/// Whether a comma item holds a LATERAL relation.
fn holds_lateral(item: &ast::TableWithJoins) -> bool {
    is_lateral_derived(&item.relation)
        || item
            .joins
            .iter()
            .any(|join| is_lateral_derived(&join.relation))
}

/// Whether a comma item holds a RIGHT or FULL join, which keeps rows its
/// left side does not reach.
fn holds_right_or_full(item: &ast::TableWithJoins) -> bool {
    item.joins.iter().any(|join| {
        matches!(
            join.join_operator,
            ast::JoinOperator::Right(_)
                | ast::JoinOperator::RightOuter(_)
                | ast::JoinOperator::FullOuter(_)
        )
    })
}

/// The names the relations of a comma item go by: each alias, or the
/// table name when it has none.
fn item_relation_names(item: &ast::TableWithJoins) -> HashSet<String> {
    std::iter::once(&item.relation)
        .chain(item.joins.iter().map(|join| &join.relation))
        .filter_map(factor_reference_name)
        .collect()
}

/// Refuse the references PostgreSQL refuses inside comma item `index`.
///
/// - An ON clause reads only the relations of its own item. A qualified
///   reference to another item is SQLSTATE `42P01`. A bare column that only
///   another item resolves is SQLSTATE `42703`.
/// - A LATERAL subquery reads only the items before it. A reference to a
///   later item is SQLSTATE `42P01`.
/// - A LATERAL subquery inside an item with a RIGHT or FULL join reads no
///   item before it. The item plans as one nested join, which no outer row
///   parameterises, so such a reference is SQLSTATE `0A000`.
fn check_item_references(
    item: &ast::TableWithJoins,
    index: usize,
    item_names: &[HashSet<String>],
    scope: &TableScope,
) -> Result<()> {
    let (before, after) = item_names.split_at(index.min(item_names.len()));
    let earlier = union_of(before);
    let later = union_of(after.get(1..).unwrap_or_default());

    for join in &item.joins {
        if let Some(on) = join_on(&join.join_operator) {
            let foreign = outside_references(on, &earlier, &later);
            if let Some(table) = foreign.into_iter().next() {
                return Err(SqlError::InvalidFromReference { table });
            }
            if let Some(names) = item_names.get(index) {
                check_bare_columns(on, names, &earlier, &later, scope)?;
            }
        }
    }

    let nested = index > 0 && holds_right_or_full(item);
    for factor in std::iter::once(&item.relation).chain(item.joins.iter().map(|j| &j.relation)) {
        let ast::TableFactor::Derived {
            lateral: true,
            subquery,
            ..
        } = factor
        else {
            continue;
        };
        let reads = query_references(subquery);
        if let Some(name) = reads.iter().find(|name| later.contains(*name)) {
            return Err(SqlError::InvalidFromReference {
                table: name.clone(),
            });
        }
        if nested && let Some(name) = reads.iter().find(|name| earlier.contains(*name)) {
            return Err(SqlError::FeatureNotSupported {
                detail: format!(
                    "a LATERAL subquery inside a FROM item with a RIGHT or FULL join reads \
                     table \"{name}\" of an earlier FROM item; write the RIGHT or FULL join \
                     in the first FROM item, or join \"{name}\" inside the subquery"
                ),
            });
        }
    }
    Ok(())
}

/// Refuse a bare column of `on` that no relation of its own item resolves
/// and a relation of another item does. PostgreSQL resolves a bare ON
/// column in the ON clause's own item only.
fn check_bare_columns(
    on: &ast::Expr,
    own: &HashSet<String>,
    earlier: &HashSet<String>,
    later: &HashSet<String>,
    scope: &TableScope,
) -> Result<()> {
    let mut bare = BareColumns::default();
    let _ = on.visit(&mut bare);
    for column in bare.columns {
        if own
            .iter()
            .any(|name| scope.relation_resolves(name, &column))
        {
            continue;
        }
        if earlier
            .iter()
            .chain(later)
            .any(|name| scope.relation_resolves(name, &column))
        {
            return Err(SqlError::UnknownColumn {
                table: own.iter().next().cloned().unwrap_or_default(),
                column,
            });
        }
    }
    Ok(())
}

/// The bare column names an expression reads outside any subquery.
#[derive(Default)]
struct BareColumns {
    depth: usize,
    columns: Vec<String>,
}

impl Visitor for BareColumns {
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
            && let ast::Expr::Identifier(ident) = expr
        {
            let column = normalize_ident(ident);
            if !self.columns.contains(&column) {
                self.columns.push(column);
            }
        }
        ControlFlow::Continue(())
    }
}

/// Every name of `items`.
fn union_of(items: &[HashSet<String>]) -> HashSet<String> {
    items
        .iter()
        .flat_map(|names| names.iter().cloned())
        .collect()
}

/// The ON predicate of a join operator, when it has one.
fn join_on(operator: &ast::JoinOperator) -> Option<&ast::Expr> {
    let constraint = match operator {
        ast::JoinOperator::Join(constraint)
        | ast::JoinOperator::Inner(constraint)
        | ast::JoinOperator::Left(constraint)
        | ast::JoinOperator::LeftOuter(constraint)
        | ast::JoinOperator::Right(constraint)
        | ast::JoinOperator::RightOuter(constraint)
        | ast::JoinOperator::FullOuter(constraint)
        | ast::JoinOperator::CrossJoin(constraint)
        | ast::JoinOperator::Semi(constraint)
        | ast::JoinOperator::LeftSemi(constraint)
        | ast::JoinOperator::RightSemi(constraint)
        | ast::JoinOperator::Anti(constraint)
        | ast::JoinOperator::LeftAnti(constraint)
        | ast::JoinOperator::RightAnti(constraint)
        | ast::JoinOperator::StraightJoin(constraint)
        | ast::JoinOperator::AsOf { constraint, .. } => constraint,
        ast::JoinOperator::CrossApply
        | ast::JoinOperator::OuterApply
        | ast::JoinOperator::ArrayJoin
        | ast::JoinOperator::LeftArrayJoin
        | ast::JoinOperator::InnerArrayJoin => return None,
    };
    match constraint {
        ast::JoinConstraint::On(on) => Some(on),
        ast::JoinConstraint::Using(_)
        | ast::JoinConstraint::Natural
        | ast::JoinConstraint::None => None,
    }
}

/// The qualifiers `on` reads that name a relation of another comma item.
fn outside_references(
    on: &ast::Expr,
    earlier: &HashSet<String>,
    later: &HashSet<String>,
) -> Vec<String> {
    let mut reads = References::default();
    let _ = on.visit(&mut reads);
    reads
        .qualifiers
        .into_iter()
        .filter(|name| !reads.defined.contains(name))
        .filter(|name| earlier.contains(name) || later.contains(name))
        .collect()
}

/// The qualifiers `query` reads that it does not define itself.
fn query_references(query: &ast::Query) -> Vec<String> {
    let mut reads = References::default();
    let _ = query.visit(&mut reads);
    reads
        .qualifiers
        .into_iter()
        .filter(|name| !reads.defined.contains(name))
        .collect()
}

/// The column qualifiers an expression or query reads, and the relation
/// names its own FROM clauses define.
#[derive(Default)]
struct References {
    qualifiers: Vec<String>,
    defined: HashSet<String>,
}

impl Visitor for References {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &ast::Expr) -> ControlFlow<()> {
        if let ast::Expr::CompoundIdentifier(parts) = expr
            && parts.len() >= 2
            && let Some(qualifier) = parts.get(parts.len() - 2)
        {
            let name = normalize_ident(qualifier);
            if !self.qualifiers.contains(&name) {
                self.qualifiers.push(name);
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &ast::TableFactor) -> ControlFlow<()> {
        if let Some(name) = factor_reference_name(factor) {
            self.defined.insert(name);
        }
        if let Ok(Some((table, _))) = crate::parser::normalize::table_name_from_factor(factor) {
            self.defined.insert(table);
        }
        ControlFlow::Continue(())
    }
}
