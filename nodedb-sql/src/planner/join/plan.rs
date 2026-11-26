// SPDX-License-Identifier: Apache-2.0

//! JOIN planning entry: builds left + right scans (or array-TVF arms),
//! attaches projection/filters/aggregation.

use sqlparser::ast::{self, Select};

use super::array_arm;
use super::constraint::extract_join_spec;
use super::derived_side::plan_derived_side;
use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::planner::lateral::outer_clauses::{LateralBody, LateralClauses, lateral_on_predicate};
use crate::planner::lateral::plan::{LateralJoinArgs, plan_lateral_join};
use crate::planner::lateral::subquery::{
    is_lateral_derived, lateral_alias_from_factor, lateral_subquery,
};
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
    let has_lateral = from
        .joins
        .iter()
        .any(|join_item| is_lateral_derived(&join_item.relation));
    let rows_scope = scope.clone().with_column_naming(ColumnNaming::JoinRow);
    let scope = if has_lateral { scope } else { &rows_scope };

    // Left side: an ARRAY_* TVF, a derived table, or a named table.
    let left_plan =
        if let Some(plan) = array_arm::try_plan_relation(&from.relation, catalog, temporal)? {
            plan
        } else if let Some(plan) =
            plan_derived_side(&from.relation, scope, catalog, functions, temporal)?
        {
            plan
        } else {
            scan_for_relation(&from.relation, scope, temporal)?
        };

    let outer_alias = scan_alias_from_relation(&from.relation)?;

    let mut current_plan = left_plan;

    for (position, join_item) in from.joins.iter().enumerate() {
        // A RIGHT or FULL join keeps rows of its right side that no left row
        // reaches, so its LATERAL subquery reads no left relation. It joins
        // as a plain derived table below.
        let right_or_full = matches!(
            join_item.join_operator,
            ast::JoinOperator::Right(_)
                | ast::JoinOperator::RightOuter(_)
                | ast::JoinOperator::FullOuter(_)
        );
        if is_lateral_derived(&join_item.relation) && !right_or_full {
            let last = position + 1 == from.joins.len();
            let lateral = LateralItem {
                join_item,
                select,
                scope,
                rows_scope: &rows_scope,
                catalog,
                functions,
                temporal,
                order_by,
            };
            // The last item of a FROM with no WHERE subquery takes the
            // LATERAL clauses, which push outer-only WHERE conjuncts down.
            if last
                && !select
                    .selection
                    .as_ref()
                    .is_some_and(crate::planner::lateral::outer_clauses::holds_subquery)
            {
                return plan_last_lateral(lateral, current_plan, outer_alias).map(Some);
            }
            current_plan = plan_lateral_rows(lateral, current_plan, outer_alias.clone())?;
            continue;
        }

        // Right side: array TVF, derived table, or named table.
        let right_plan = if let Some(plan) =
            array_arm::try_plan_relation(&join_item.relation, catalog, temporal)?
        {
            plan
        } else if let Some(plan) =
            plan_derived_side(&join_item.relation, scope, catalog, functions, temporal)?
        {
            plan
        } else if let Some(plan) = super::derived_side::plan_right_lateral_side(
            &join_item.relation,
            scope,
            &relations_before(from, position),
            catalog,
            functions,
            temporal,
        )? {
            plan
        } else {
            scan_for_relation(&join_item.relation, scope, temporal)?
        };

        let right_ids = right_side_identifiers(&join_item.relation)?;
        let (join_type, mut on_keys, condition) = extract_join_spec(
            &join_item.join_operator,
            &rows_scope,
            right_ids.first().map(String::as_str),
        )?;

        // Orient equi-keys to FROM order: `on.0` must reference the left input
        // and `on.1` the right input. The ON clause may write the operands in
        // either order (`ON right.k = left.k`); the physical join builds the
        // hash index on the right key, so a reversed pair would index the wrong
        // side and match zero rows.
        super::constraint::orient_keys_to_sides(&mut on_keys, &right_ids);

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

    super::joined_tail::finish_joined_select(super::joined_tail::JoinedSelect {
        select,
        plan: current_plan,
        scope: &rows_scope,
        catalog,
        functions,
        temporal,
        order_by,
    })
    .map(Some)
}

/// One `JOIN LATERAL` item of a FROM clause, and what planning it reads.
struct LateralItem<'a> {
    join_item: &'a ast::Join,
    select: &'a Select,
    /// The scope the LATERAL planner reads references in, as written.
    scope: &'a TableScope,
    /// The scope naming fields by their merged-row qualifier.
    rows_scope: &'a TableScope,
    catalog: &'a dyn SqlCatalog,
    functions: &'a FunctionRegistry,
    temporal: crate::TemporalScope,
    order_by: Option<&'a ast::OrderBy>,
}

impl LateralItem<'_> {
    fn alias(&self) -> Result<String> {
        lateral_alias_from_factor(&self.join_item.relation)?.ok_or_else(|| SqlError::Unsupported {
            detail: "LATERAL subquery requires an alias (e.g. LATERAL (...) AS x)".into(),
        })
    }

    fn clauses<'b>(&'b self, lateral_alias: &'b str) -> LateralClauses<'b> {
        LateralClauses {
            select: self.select,
            scope: self.scope,
            functions: self.functions,
            lateral_alias,
            order_by: self.order_by,
        }
    }

    /// Plan the LATERAL join of `outer` with `projection` as its SELECT list.
    fn body(
        &self,
        outer: SqlPlan,
        outer_alias: Option<String>,
        lateral_alias: &str,
        projection: Vec<Projection>,
    ) -> Result<LateralBody> {
        let on = lateral_on_predicate(&self.join_item.join_operator, self.scope)?;
        let body = plan_lateral_join(LateralJoinArgs {
            outer_plan: outer,
            outer_alias,
            subquery: lateral_subquery(&self.join_item.relation)?,
            lateral_alias,
            left_join: is_left_join_operator(&self.join_item.join_operator),
            outer_projection: projection,
            outer_scope: self.scope,
            catalog: self.catalog,
            functions: self.functions,
            temporal: self.temporal,
        })?;
        match on {
            Some(on) => body.with_on(on, self.rows_scope),
            None => Ok(body),
        }
    }
}

/// Plan the last `JOIN LATERAL` of a FROM clause and the SELECT body's own
/// clauses over its rows.
fn plan_last_lateral(
    lateral: LateralItem<'_>,
    mut outer: SqlPlan,
    outer_alias: Option<String>,
) -> Result<SqlPlan> {
    let lateral_alias = lateral.alias()?;
    let clauses = lateral.clauses(&lateral_alias);
    let joined = clauses.split_predicates(&mut outer)?;
    let projection =
        super::super::select::convert_projection(&lateral.select.projection, lateral.scope)?;
    let body = lateral.body(outer, outer_alias, &lateral_alias, projection)?;
    clauses.finish(body, joined)
}

/// Plan a `JOIN LATERAL` whose rows a later join or a WHERE subquery reads.
/// The plan emits every merged field.
fn plan_lateral_rows(
    lateral: LateralItem<'_>,
    outer: SqlPlan,
    outer_alias: Option<String>,
) -> Result<SqlPlan> {
    let lateral_alias = lateral.alias()?;
    let body = lateral.body(outer, outer_alias, &lateral_alias, Vec::new())?;
    Ok(body.into_rows())
}

/// The names the relations before join item `position` of `from` go by.
fn relations_before(from: &ast::TableWithJoins, position: usize) -> Vec<String> {
    std::iter::once(&from.relation)
        .chain(from.joins.iter().take(position).map(|j| &j.relation))
        .filter_map(crate::resolver::derived::factor_reference_name)
        .collect()
}

/// Collect the normalized identifiers (alias and/or table name) by which a
/// right-side join relation can be referenced in an ON clause. Used to orient
/// equi-keys so the right-side operand is always `on.1`.
fn right_side_identifiers(factor: &ast::TableFactor) -> Result<Vec<String>> {
    let mut ids = Vec::new();
    if let Some((name, alias)) = crate::parser::normalize::table_name_from_factor(factor)? {
        if let Some(alias) = alias {
            ids.push(alias);
        }
        ids.push(name);
    } else if let Some(alias) = derived_alias(factor)? {
        ids.push(alias);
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

/// True when the join operator represents a LEFT join variant.
fn is_left_join_operator(op: &ast::JoinOperator) -> bool {
    matches!(
        op,
        ast::JoinOperator::Left(_) | ast::JoinOperator::LeftOuter(_)
    )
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
    let table = scope
        .tables
        .values()
        .find(|t| t.name == rel_name || t.alias.as_deref() == Some(&rel_name))
        .ok_or_else(|| SqlError::UnknownTable {
            name: rel_name.clone(),
        })?;
    temporal.require_bitemporal(&table.name, table.info.bitemporal)?;
    Ok(SqlPlan::Scan {
        collection: table.name.clone(),
        alias: rel_alias.or_else(|| table.alias.clone()),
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
