// SPDX-License-Identifier: Apache-2.0

//! One `JOIN LATERAL` item of a join chain, and its planning.

use sqlparser::ast::{self, Select};

use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::planner::lateral::body::LateralBody;
use crate::planner::lateral::outer_clauses::{LateralClauses, lateral_on_predicate};
use crate::planner::lateral::plan::{LateralJoinArgs, LateralOuter, plan_lateral_join};
use crate::planner::lateral::subquery::{lateral_alias_from_factor, lateral_subquery};
use crate::resolver::columns::TableScope;
use crate::types::*;

/// One `JOIN LATERAL` item of a FROM clause, and what planning it reads.
pub(super) struct LateralItem<'a> {
    pub join_item: &'a ast::Join,
    pub select: &'a Select,
    /// The scope the LATERAL planner reads references in, as written.
    pub scope: &'a TableScope,
    /// The scope naming fields by their merged-row qualifier.
    pub rows_scope: &'a TableScope,
    pub catalog: &'a dyn SqlCatalog,
    pub functions: &'a FunctionRegistry,
    pub temporal: crate::TemporalScope,
    pub order_by: Option<&'a ast::OrderBy>,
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

    /// Plan the LATERAL join of `outer_plan` with `projection` as its SELECT
    /// list.
    fn body(
        &self,
        outer_plan: SqlPlan,
        outer: LateralOuter,
        lateral_alias: &str,
        projection: Vec<Projection>,
    ) -> Result<LateralBody> {
        let on = lateral_on_predicate(&self.join_item.join_operator, self.scope)?;
        let body = plan_lateral_join(LateralJoinArgs {
            outer_plan,
            outer,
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
pub(super) fn plan_last_lateral(
    lateral: LateralItem<'_>,
    mut outer_plan: SqlPlan,
    outer: LateralOuter,
) -> Result<SqlPlan> {
    let lateral_alias = lateral.alias()?;
    let clauses = lateral.clauses(&lateral_alias);
    let joined = clauses.split_predicates(&mut outer_plan)?;
    let projection =
        crate::planner::select::convert_projection(&lateral.select.projection, lateral.scope)?;
    let body = lateral.body(outer_plan, outer, &lateral_alias, projection)?;
    clauses.finish(body, joined)
}

/// Plan a `JOIN LATERAL` whose rows a later join or a WHERE subquery reads.
/// The plan emits every merged field.
pub(super) fn plan_lateral_rows(
    lateral: LateralItem<'_>,
    outer_plan: SqlPlan,
    outer: LateralOuter,
) -> Result<SqlPlan> {
    let lateral_alias = lateral.alias()?;
    let body = lateral.body(outer_plan, outer, &lateral_alias, Vec::new())?;
    Ok(body.into_rows())
}

/// True when the join operator represents a LEFT join variant.
fn is_left_join_operator(op: &ast::JoinOperator) -> bool {
    matches!(
        op,
        ast::JoinOperator::Left(_) | ast::JoinOperator::LeftOuter(_)
    )
}
