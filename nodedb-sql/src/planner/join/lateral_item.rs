// SPDX-License-Identifier: Apache-2.0

//! One `JOIN LATERAL` item of a join chain, and its planning.

use sqlparser::ast::{self, Select};

use super::joined_tail::{JoinedSelect, finish_joined_select};
use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::planner::lateral::body::LateralBody;
use crate::planner::lateral::on_subquery::{OnPredicate, OnSubqueryScope};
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
            temporal: self.temporal,
            lateral_alias,
            order_by: self.order_by,
        }
    }

    /// The ON predicate, split into its plain and its subquery conjuncts.
    /// `None` for `ON true` and for a join with no constraint.
    fn on(&self) -> Result<Option<OnPredicate>> {
        Ok(
            lateral_on_predicate(&self.join_item.join_operator, self.scope)?
                .map(OnPredicate::split),
        )
    }

    fn left_join(&self) -> bool {
        is_left_join_operator(&self.join_item.join_operator)
    }

    fn on_scope(&self) -> OnSubqueryScope<'_> {
        OnSubqueryScope {
            rows_scope: self.rows_scope,
            catalog: self.catalog,
            functions: self.functions,
            temporal: self.temporal,
        }
    }

    /// The subquery conjuncts of an INNER or CROSS LATERAL's ON predicate.
    /// They join the lateral rows. A LEFT join tests its own, so it has none.
    fn joined_on_subqueries<'a>(&self, on: Option<&'a OnPredicate>) -> Option<&'a ast::Expr> {
        on.and_then(|on| on.subqueries.as_ref())
            .filter(|_| !self.left_join())
    }

    /// Plan the LATERAL join of `outer_plan` with `projection` as its SELECT
    /// list, joined on the plain conjuncts of `on`. A LEFT join also tests
    /// the subquery conjuncts per merged row.
    fn body(
        &self,
        outer_plan: SqlPlan,
        outer: LateralOuter,
        lateral_alias: &str,
        projection: Vec<Projection>,
        on: Option<&OnPredicate>,
    ) -> Result<LateralBody> {
        let left_join = self.left_join();
        let tested = on
            .and_then(|on| on.subqueries.as_ref())
            .filter(|_| left_join);
        let body = plan_lateral_join(LateralJoinArgs {
            outer_plan,
            outer,
            subquery: lateral_subquery(&self.join_item.relation)?,
            lateral_alias,
            left_join,
            on_subqueries: tested.is_some(),
            outer_projection: projection,
            outer_scope: self.scope,
            catalog: self.catalog,
            functions: self.functions,
            temporal: self.temporal,
        })?;
        let body = match on.and_then(|on| on.plain.as_ref()) {
            Some(plain) => body.with_on(plain, self.rows_scope)?,
            None => body,
        };
        match tested {
            Some(predicate) => body.with_on_subqueries(self.on_scope().tests(predicate)?),
            None => Ok(body),
        }
    }

    /// The merged rows of the LATERAL join, joined with the subqueries of an
    /// INNER or CROSS LATERAL's ON predicate.
    fn rows(
        &self,
        outer_plan: SqlPlan,
        outer: LateralOuter,
        on: Option<&OnPredicate>,
    ) -> Result<SqlPlan> {
        let lateral_alias = self.alias()?;
        let rows = self
            .body(outer_plan, outer, &lateral_alias, Vec::new(), on)?
            .into_rows();
        match self.joined_on_subqueries(on) {
            Some(predicate) => self.on_scope().join_rows(rows, predicate),
            None => Ok(rows),
        }
    }
}

/// Plan the last `JOIN LATERAL` of a FROM clause and the SELECT body's own
/// clauses over its rows.
///
/// The ON subqueries of an INNER or CROSS LATERAL join its rows, so the
/// SELECT body reads those joined rows as it reads a join chain's.
pub(super) fn plan_last_lateral(
    lateral: LateralItem<'_>,
    mut outer_plan: SqlPlan,
    outer: LateralOuter,
) -> Result<SqlPlan> {
    let on = lateral.on()?;
    if lateral.joined_on_subqueries(on.as_ref()).is_some() {
        let rows = lateral.rows(outer_plan, outer, on.as_ref())?;
        return finish_joined_select(JoinedSelect {
            select: lateral.select,
            plan: rows,
            scope: lateral.rows_scope,
            catalog: lateral.catalog,
            functions: lateral.functions,
            temporal: lateral.temporal,
            order_by: lateral.order_by,
        });
    }
    let lateral_alias = lateral.alias()?;
    let clauses = lateral.clauses(&lateral_alias);
    let joined = clauses.split_predicates(&mut outer_plan)?;
    let projection = crate::planner::window::convert_windowed_projection(
        &lateral.select.projection,
        lateral.scope,
    )?;
    let body = lateral.body(outer_plan, outer, &lateral_alias, projection, on.as_ref())?;
    clauses.finish(body, joined)
}

/// Plan a `JOIN LATERAL` whose rows a later join or a WHERE subquery reads.
/// The plan emits every merged field.
pub(super) fn plan_lateral_rows(
    lateral: LateralItem<'_>,
    outer_plan: SqlPlan,
    outer: LateralOuter,
) -> Result<SqlPlan> {
    let on = lateral.on()?;
    lateral.rows(outer_plan, outer, on.as_ref())
}

/// True when the join operator represents a LEFT join variant.
fn is_left_join_operator(op: &ast::JoinOperator) -> bool {
    matches!(
        op,
        ast::JoinOperator::Left(_) | ast::JoinOperator::LeftOuter(_)
    )
}
