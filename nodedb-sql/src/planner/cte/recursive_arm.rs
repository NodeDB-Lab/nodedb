// SPDX-License-Identifier: Apache-2.0

//! The recursive arm of a collection-backed `WITH RECURSIVE`.
//!
//! The arm joins the anchor's collection to the CTE by a column equality.
//! Each iteration follows that link from the rows of the iteration before it.
//! The arm's remaining conjuncts split by what they read:
//! - conjuncts over the collection alone filter its rows once,
//! - every other conjunct filters the joined row.

use sqlparser::ast;

use crate::error::{Result, SqlError};
use crate::parser::normalize::{normalize_object_name_checked, table_name_from_factor};
use crate::planner::ast_helpers::strip_and_convert_filters;
use crate::planner::select::{CteCatalog, convert_where_to_filters};
use crate::resolver::columns::{ColumnNaming, TableScope};
use crate::types::plan::referenced_columns;
use crate::types::*;

use super::recursive_anchor::{Anchor, ArmContext, ArmOutput, arm_columns, refuse_star_options};
use super::recursive_clauses::{
    Arm, join_constraint, refuse, refuse_subqueries, refuse_unread_clauses,
};
use super::validate::table_ref_matches;

const LINK: &str = "Join the anchor's collection to the CTE by one column equality, \
                    such as JOIN cte ON collection.parent = cte.id";

/// The planned recursive arm.
pub(super) struct RecursiveArm {
    /// `(collection_column, cte_column)`.
    pub link: (String, String),
    /// Conjuncts over the collection alone, naming its bare columns.
    pub collection_filters: Vec<Filter>,
    pub step: RecursiveStep,
}

/// The two relations of the arm's FROM clause, by reference name.
struct ArmRelations {
    collection: String,
    working: String,
    /// The arm's conjuncts: the join conditions, then WHERE.
    conjuncts: Vec<ast::Expr>,
}

/// Whether the arm's SELECT list is one star over its collection.
pub(super) fn reads_whole_rows(select: &ast::Select, cte_name: &str) -> bool {
    let [
        ast::SelectItem::QualifiedWildcard(
            ast::SelectItemQualifiedWildcardKind::ObjectName(name),
            _,
        ),
    ] = select.projection.as_slice()
    else {
        return false;
    };
    let Ok(star) = normalize_object_name_checked(name) else {
        return false;
    };
    factors(select).any(|factor| {
        !table_ref_matches(factor, cte_name)
            && matches!(
                table_name_from_factor(factor),
                Ok(Some((table, alias))) if alias.as_ref().unwrap_or(&table) == &star
            )
    })
}

/// Plan the recursive arm against the planned anchor.
pub(super) fn plan_arm(
    ctx: ArmContext<'_>,
    select: &ast::Select,
    anchor: &Anchor,
) -> Result<RecursiveArm> {
    let arm = Arm::Recursive;
    refuse_unread_clauses(select, arm, ctx.functions)?;
    refuse_subqueries(select, arm)?;
    let relations = arm_relations(ctx, select, anchor)?;

    let (info, star) = anchor.relation.clone();
    let catalog = CteCatalog {
        inner: ctx.catalog,
        relations: vec![(ctx.cte_name.to_owned(), info)],
        stars: vec![(ctx.cte_name.to_owned(), star)],
        mixed: Vec::new(),
    };
    let arm_ctx = ArmContext {
        catalog: &catalog,
        ..ctx
    };
    // The step evaluates over the joined row, keyed `relation.column`.
    let scope = TableScope::resolve_from(&catalog, ctx.functions, ctx.temporal, &select.from)?
        .with_column_naming(ColumnNaming::JoinRow);
    check_using(select, &scope)?;

    let mut collection_table = anchor.table.clone();
    collection_table.alias = Some(relations.collection.clone());
    let collection_scope = TableScope::single(collection_table)?;

    let mut link = None;
    let mut collection_filters = Vec::new();
    let mut filters = Vec::new();
    for conjunct in relations.conjuncts {
        let joined = convert_where_to_filters(&conjunct, &scope)?;
        if link.is_none() {
            link = joined
                .first()
                .and_then(|filter| column_link(filter, &relations.collection, &relations.working));
            if link.is_some() {
                continue;
            }
        }
        if reads_relation(&joined, &relations.working) {
            filters.extend(joined);
        } else {
            collection_filters.extend(strip_and_convert_filters(
                vec![conjunct],
                &relations.collection,
                &collection_scope,
            )?);
        }
    }
    let Some(link) = link else {
        return Err(refuse(arm, "a join with no column equality", LINK));
    };

    let projection = match &anchor.output {
        ArmOutput::WholeRows => {
            refuse_star_options(&select.projection, arm)?;
            Vec::new()
        }
        ArmOutput::Columns(names) => {
            let columns = arm_columns(arm_ctx, &select.projection, &scope, arm)?;
            if columns.len() != names.len() {
                return Err(SqlError::Arity {
                    detail: format!(
                        "WITH RECURSIVE CTE '{}': the anchor arm returns {} column(s) and the \
                         recursive arm returns {}. Return the same columns in both arms",
                        ctx.cte_name,
                        names.len(),
                        columns.len()
                    ),
                });
            }
            columns
                .into_iter()
                .zip(names)
                .map(|(column, output)| Projection::Computed {
                    expr: column.expr,
                    alias: output.name.clone(),
                })
                .collect()
        }
    };
    Ok(RecursiveArm {
        link,
        collection_filters,
        step: RecursiveStep {
            collection_alias: relations.collection,
            working_alias: relations.working,
            filters,
            projection,
        },
    })
}

/// Every relation of the FROM clause.
fn factors(select: &ast::Select) -> impl Iterator<Item = &ast::TableFactor> {
    select.from.iter().flat_map(|from| {
        std::iter::once(&from.relation).chain(from.joins.iter().map(|join| &join.relation))
    })
}

/// Resolve the arm's FROM clause to the anchor's collection and the CTE.
fn arm_relations(
    ctx: ArmContext<'_>,
    select: &ast::Select,
    anchor: &Anchor,
) -> Result<ArmRelations> {
    let arm = Arm::Recursive;
    let mut collection = None;
    let mut working = None;
    for factor in factors(select) {
        let named = match factor {
            ast::TableFactor::Table { args: None, .. } => table_name_from_factor(factor)?,
            _ => None,
        };
        let Some((name, alias)) = named else {
            return Err(refuse(arm, &format!("the relation '{factor}'"), LINK));
        };
        let reference = alias.unwrap_or_else(|| name.clone());
        let slot = if table_ref_matches(factor, ctx.cte_name) {
            &mut working
        } else if name == anchor.table.name {
            &mut collection
        } else {
            return Err(refuse(
                arm,
                &format!(
                    "the collection '{name}', which the anchor arm does not read ('{}'),",
                    anchor.table.name
                ),
                LINK,
            ));
        };
        if slot.replace(reference).is_some() {
            return Err(refuse(
                arm,
                &format!("a second reference to '{name}'"),
                LINK,
            ));
        }
    }
    let Some(working) = working else {
        return Err(SqlError::InvalidRecursiveSelfRef {
            cte_name: ctx.cte_name.to_owned(),
            reason: "the recursive arm does not read it; join it, or remove RECURSIVE".into(),
        });
    };
    let Some(collection) = collection else {
        return Err(refuse(
            arm,
            &format!("a FROM clause without '{}'", anchor.table.name),
            LINK,
        ));
    };

    let mut conjuncts = Vec::new();
    for join in select.from.iter().flat_map(|from| &from.joins) {
        use ast::JoinOperator::{CrossJoin, Inner, Join};
        if !matches!(join.join_operator, Join(_) | Inner(_) | CrossJoin(_)) {
            return Err(refuse(arm, "a join other than an inner join", LINK));
        }
        match join_constraint(&join.join_operator) {
            Some(ast::JoinConstraint::On(condition)) => {
                split_conjuncts(condition, &mut conjuncts);
            }
            Some(ast::JoinConstraint::Using(columns)) => {
                for column in columns {
                    conjuncts.push(using_equality(column, &collection, &working)?);
                }
            }
            Some(ast::JoinConstraint::Natural) => {
                return Err(refuse(arm, "a NATURAL join", LINK));
            }
            Some(ast::JoinConstraint::None) | None => {}
        }
    }
    if let Some(predicate) = &select.selection {
        split_conjuncts(predicate, &mut conjuncts);
    }
    Ok(ArmRelations {
        collection,
        working,
        conjuncts,
    })
}

/// The conjuncts of `expr`, through AND and parentheses.
fn split_conjuncts(expr: &ast::Expr, out: &mut Vec<ast::Expr>) {
    match expr {
        ast::Expr::Nested(inner) => split_conjuncts(inner, out),
        ast::Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::And,
            right,
        } => {
            split_conjuncts(left, out);
            split_conjuncts(right, out);
        }
        other => out.push(other.clone()),
    }
}

/// `collection.column = working.column` for one `USING` column.
fn using_equality(column: &ast::ObjectName, collection: &str, working: &str) -> Result<ast::Expr> {
    let name = normalize_object_name_checked(column)?;
    let side = |relation: &str| {
        ast::Expr::CompoundIdentifier(vec![
            ast::Ident::with_quote('"', relation),
            ast::Ident::with_quote('"', name.clone()),
        ])
    };
    Ok(ast::Expr::BinaryOp {
        left: Box::new(side(collection)),
        op: ast::BinaryOperator::Eq,
        right: Box::new(side(working)),
    })
}

/// Check that both relations carry each `USING` column.
fn check_using(select: &ast::Select, scope: &TableScope) -> Result<()> {
    for join in select.from.iter().flat_map(|from| &from.joins) {
        let Some(ast::JoinConstraint::Using(columns)) = join_constraint(&join.join_operator) else {
            continue;
        };
        let right =
            table_name_from_factor(&join.relation)?.map(|(name, alias)| alias.unwrap_or(name));
        for column in columns {
            scope.check_using_column(right.as_deref(), &normalize_object_name_checked(column)?)?;
        }
    }
    Ok(())
}

/// The `(collection_column, cte_column)` pair of a column equality between
/// the two relations, whichever side names which.
fn column_link(filter: &Filter, collection: &str, working: &str) -> Option<(String, String)> {
    let FilterExpr::Expr(SqlExpr::BinaryOp {
        left,
        op: BinaryOp::Eq,
        right,
    }) = &filter.expr
    else {
        return None;
    };
    let (left, right) = (relation_column(left)?, relation_column(right)?);
    if left.0 == collection && right.0 == working {
        Some((left.1.to_owned(), right.1.to_owned()))
    } else if left.0 == working && right.0 == collection {
        Some((right.1.to_owned(), left.1.to_owned()))
    } else {
        None
    }
}

fn relation_column(expr: &SqlExpr) -> Option<(&str, &str)> {
    match expr {
        SqlExpr::Column {
            table: Some(table),
            name,
        } => Some((table, name)),
        _ => None,
    }
}

/// Whether a joined-row predicate reads a column of `relation`.
fn reads_relation(filters: &[Filter], relation: &str) -> bool {
    let prefix = format!("{relation}.");
    filters.iter().any(|filter| match &filter.expr {
        FilterExpr::Expr(expr) => referenced_columns(expr)
            .iter()
            .any(|column| column.starts_with(&prefix)),
        // The converter yields expressions only. Any other shape filters the
        // joined row, which holds every column.
        _ => true,
    })
}

#[cfg(test)]
#[path = "recursive_arm_tests.rs"]
mod tests;
