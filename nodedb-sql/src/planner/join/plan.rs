// SPDX-License-Identifier: Apache-2.0

//! JOIN planning entry: builds left + right scans (or array-TVF arms),
//! attaches projection/filters/aggregation.

use sqlparser::ast::{self, Select};

use super::array_arm;
use super::constraint::extract_join_spec;
use super::derived_side::{plan_derived_side, plan_right_lateral_side};
use super::lateral_item::{LateralItem, plan_last_lateral, plan_lateral_rows};
use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::planner::lateral::plan::LateralOuter;
use crate::planner::lateral::predicate_walk::holds_subquery;
use crate::planner::lateral::subquery::is_lateral_derived;
use crate::resolver::columns::{ColumnNaming, TableScope};
use crate::types::*;

pub fn plan_join_from_select(
    select: &Select,
    scope: &TableScope,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
    order_by: Option<&ast::OrderBy>,
) -> Result<Option<SqlPlan>> {
    let from = &select.from[0];

    // Every clause over the join reads its merged rows, which key each field
    // `qualifier.column`, so a column reference names its owning relation's
    // qualifier. A LATERAL body reads its outer row through its own
    // correlation, so the LATERAL planner reads references as written.
    let rows_scope = scope.clone().with_column_naming(ColumnNaming::JoinRow);
    let scope = if chain_holds_lateral(from) {
        scope
    } else {
        &rows_scope
    };
    let chain = JoinChain {
        select,
        scope,
        rows_scope: &rows_scope,
        catalog,
        functions,
        temporal,
        order_by,
    };
    match chain.plan(from, true)? {
        ChainPlan::Finished(plan) => Ok(Some(plan)),
        ChainPlan::Rows(plan) => {
            super::joined_tail::finish_joined_select(super::joined_tail::JoinedSelect {
                select,
                plan,
                scope: &rows_scope,
                catalog,
                functions,
                temporal,
                order_by,
            })
            .map(Some)
        }
    }
}

/// What planning a join chain produced.
enum ChainPlan {
    /// The chain's merged rows, before the SELECT body's clauses apply.
    Rows(SqlPlan),
    /// The whole SELECT, planned by its last `JOIN LATERAL`.
    Finished(SqlPlan),
}

/// What planning the join chains of one SELECT reads.
struct JoinChain<'a> {
    select: &'a Select,
    /// The scope a LATERAL planner reads references in.
    scope: &'a TableScope,
    /// The scope naming fields by their merged-row qualifier.
    rows_scope: &'a TableScope,
    catalog: &'a dyn SqlCatalog,
    functions: &'a FunctionRegistry,
    temporal: crate::TemporalScope,
    order_by: Option<&'a ast::OrderBy>,
}

impl JoinChain<'_> {
    /// Plan `from` as a left-deep join chain. With `finish`, a last
    /// `JOIN LATERAL` also plans the SELECT body's clauses.
    fn plan(&self, from: &ast::TableWithJoins, finish: bool) -> Result<ChainPlan> {
        let mut current_plan = self.relation_plan(&from.relation)?;
        let first_alias = scan_alias_from_relation(&from.relation)?;

        for (position, join_item) in from.joins.iter().enumerate() {
            // A RIGHT or FULL join keeps rows of its right side that no left
            // row reaches, so its LATERAL subquery reads no left relation. It
            // joins as a plain derived table below.
            let right_or_full = matches!(
                join_item.join_operator,
                ast::JoinOperator::Right(_)
                    | ast::JoinOperator::RightOuter(_)
                    | ast::JoinOperator::FullOuter(_)
            );
            if is_lateral_derived(&join_item.relation) && !right_or_full {
                // The first join's outer side is one relation. A later join's
                // outer side emits merged rows.
                let outer = if position == 0 {
                    LateralOuter::Relation(first_alias.clone())
                } else {
                    LateralOuter::Merged(relations_before(from, position))
                };
                let lateral = LateralItem {
                    join_item,
                    select: self.select,
                    scope: self.scope,
                    rows_scope: self.rows_scope,
                    catalog: self.catalog,
                    functions: self.functions,
                    temporal: self.temporal,
                    order_by: self.order_by,
                };
                // The last item of a FROM with no clause subquery takes the
                // LATERAL clauses, which push outer-only WHERE conjuncts down.
                // Any subquery in WHERE, SELECT, or HAVING routes through
                // `finish_joined_select`, which joins them over the merged rows.
                let last = position + 1 == from.joins.len();
                if finish && last && !select_clauses_hold_subquery(self.select) {
                    return plan_last_lateral(lateral, current_plan, outer)
                        .map(ChainPlan::Finished);
                }
                current_plan = plan_lateral_rows(lateral, current_plan, outer)?;
                continue;
            }

            let right_plan = match plan_right_lateral_side(
                &join_item.relation,
                self.scope,
                &relations_before(from, position),
                self.catalog,
                self.functions,
                self.temporal,
            )? {
                Some(plan) => plan,
                None => self.relation_plan(&join_item.relation)?,
            };

            let left_ids = relations_before(from, position);
            let right_ids = right_side_identifiers(&join_item.relation)?;
            let (join_type, on_keys, condition) = extract_join_spec(
                &join_item.join_operator,
                self.rows_scope,
                &left_ids,
                &right_ids,
            )?;

            current_plan = SqlPlan::Join {
                left: Box::new(current_plan),
                right: Box::new(right_plan),
                on: on_keys,
                join_type,
                condition,
                limit: None,
                projection: Vec::new(),
                filters: Vec::new(),
            };
        }
        Ok(ChainPlan::Rows(current_plan))
    }

    /// The plan of one relation of a chain: an ARRAY_* TVF, a derived table,
    /// a parenthesised join, or a named table.
    ///
    /// A parenthesised join is a comma item that holds a RIGHT or FULL join.
    /// It plans as its own chain, and its merged rows key each field by its
    /// own qualifier.
    fn relation_plan(&self, relation: &ast::TableFactor) -> Result<SqlPlan> {
        if let Some(plan) = array_arm::try_plan_relation(relation, self.catalog, self.temporal)? {
            return Ok(plan);
        }
        if let Some(plan) = plan_derived_side(
            relation,
            self.scope,
            self.catalog,
            self.functions,
            self.temporal,
        )? {
            return Ok(plan);
        }
        if let ast::TableFactor::NestedJoin {
            table_with_joins, ..
        } = relation
        {
            return match self.plan(table_with_joins, false)? {
                ChainPlan::Rows(plan) | ChainPlan::Finished(plan) => Ok(plan),
            };
        }
        // A LATERAL relation that opens a chain has no relation before it,
        // so it plans as a plain derived table.
        if let Some(plan) = plan_right_lateral_side(
            relation,
            self.scope,
            &[],
            self.catalog,
            self.functions,
            self.temporal,
        )? {
            return Ok(plan);
        }
        scan_for_relation(relation, self.scope, self.temporal)
    }
}

/// Whether any clause of `select` evaluated over the FROM rows (WHERE,
/// SELECT list, or HAVING) holds a subquery.
fn select_clauses_hold_subquery(select: &Select) -> bool {
    select.selection.as_ref().is_some_and(holds_subquery)
        || select.having.as_ref().is_some_and(holds_subquery)
        || select.projection.iter().any(|item| match item {
            ast::SelectItem::UnnamedExpr(expr)
            | ast::SelectItem::ExprWithAlias { expr, .. }
            | ast::SelectItem::ExprWithAliases { expr, .. } => holds_subquery(expr),
            ast::SelectItem::Wildcard(_) | ast::SelectItem::QualifiedWildcard(..) => false,
        })
}

/// Whether a join chain holds a `JOIN LATERAL` item, in a parenthesised
/// join too.
fn chain_holds_lateral(from: &ast::TableWithJoins) -> bool {
    from.joins.iter().any(|join_item| {
        is_lateral_derived(&join_item.relation)
            || matches!(
                &join_item.relation,
                ast::TableFactor::NestedJoin { table_with_joins, .. }
                    if chain_holds_lateral(table_with_joins)
            )
    }) || matches!(
        &from.relation,
        ast::TableFactor::NestedJoin { table_with_joins, .. }
            if chain_holds_lateral(table_with_joins)
    )
}

/// The names the relations before join item `position` of `from` go by,
/// with the relations of each parenthesised join.
fn relations_before(from: &ast::TableWithJoins, position: usize) -> Vec<String> {
    let mut names = Vec::new();
    std::iter::once(&from.relation)
        .chain(from.joins.iter().take(position).map(|j| &j.relation))
        .for_each(|factor| factor_names(factor, &mut names));
    names
}

/// Push the scope keys the relations of `factor` go by onto `names`.
fn factor_names(factor: &ast::TableFactor, names: &mut Vec<String>) {
    match factor {
        ast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            names.extend(relations_before(
                table_with_joins,
                table_with_joins.joins.len(),
            ));
        }
        ast::TableFactor::Table {
            args: Some(args),
            alias: None,
            ..
        } => {
            if let Some(arg) = args.args.first().and_then(extract_first_string_arg) {
                names.push(arg);
            } else if let Some(name) = crate::resolver::derived::factor_reference_name(factor) {
                names.push(name);
            }
        }
        _ => {
            if let Some(name) = crate::resolver::derived::factor_reference_name(factor) {
                names.push(name);
            }
        }
    }
}

/// Extract a string-literal first positional argument for unaliased `ARRAY_*` TVFs.
fn extract_first_string_arg(arg: &ast::FunctionArg) -> Option<String> {
    let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(expr)) = arg else {
        return None;
    };
    match expr {
        ast::Expr::Value(v) => match &v.value {
            ast::Value::SingleQuotedString(s) | ast::Value::DoubleQuotedString(s) => {
                Some(s.clone())
            }
            _ => None,
        },
        _ => None,
    }
}

/// Collect the active scope keys (`alias` if aliased, else table name, or nested
/// factor keys) for the right side of a join. Using only the active scope key
/// prevents a self-join (`users JOIN users AS b`) from claiming `users` on the
/// right side as well as the left.
fn right_side_identifiers(factor: &ast::TableFactor) -> Result<Vec<String>> {
    let mut ids = Vec::new();
    match factor {
        ast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            ids.extend(relations_before(
                table_with_joins,
                table_with_joins.joins.len(),
            ));
        }
        ast::TableFactor::Table {
            args: Some(_),
            alias: None,
            ..
        } => {
            // Validate table name, then push the array TVF scope key if present.
            let _ = crate::parser::normalize::table_name_from_factor(factor)?;
            factor_names(factor, &mut ids);
        }
        _ => {
            if let Some((name, alias)) = crate::parser::normalize::table_name_from_factor(factor)? {
                ids.push(alias.unwrap_or(name));
            } else if let Some(alias) = derived_alias(factor)? {
                ids.push(alias);
            }
        }
    }
    Ok(ids)
}

/// Extract an alias (or table name) from a named-table `TableFactor`, or the
/// alias of a derived table.
fn scan_alias_from_relation(factor: &ast::TableFactor) -> Result<Option<String>> {
    match crate::parser::normalize::table_name_from_factor(factor)? {
        Some((name, alias)) => Ok(Some(alias.unwrap_or(name))),
        None => derived_alias(factor),
    }
}

/// The alias of a derived-table `TableFactor`, `None` for any other factor.
fn derived_alias(factor: &ast::TableFactor) -> Result<Option<String>> {
    match factor {
        ast::TableFactor::Derived {
            alias: Some(alias), ..
        } => crate::reserved::check_ast_identifier(&alias.name).map(Some),
        _ => Ok(None),
    }
}

/// Build a `SqlPlan::Scan` for a named-table TableFactor.
///
/// The statement's `FOR SYSTEM_TIME` / `FOR VALID_TIME` scope applies to
/// every joined relation, so each side must be bitemporal.
fn scan_for_relation(
    rel: &ast::TableFactor,
    scope: &TableScope,
    temporal: crate::TemporalScope,
) -> Result<SqlPlan> {
    let (rel_name, rel_alias) =
        crate::parser::normalize::table_name_from_factor(rel)?.ok_or_else(|| {
            SqlError::Unsupported {
                detail: "non-table JOIN target".into(),
            }
        })?;
    // The scope keys a relation by its alias, else its name. A search by
    // collection name matches every alias of a collection joined to itself,
    // and an alias spelled as another collection's name.
    let reference = rel_alias.as_deref().unwrap_or(&rel_name);
    let table = scope
        .tables
        .get(reference)
        .ok_or_else(|| SqlError::UnknownTable {
            name: rel_name.clone(),
        })?;
    temporal.require_bitemporal(&table.name, table.info.bitemporal)?;
    Ok(SqlPlan::Scan {
        collection: table.name.clone(),
        alias: rel_alias,
        engine: table.info.engine,
        filters: Vec::new(),
        projection: Vec::new(),
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
        window_functions: Vec::new(),
        temporal,
    })
}
