// SPDX-License-Identifier: Apache-2.0

//! The pass that walks a plan and refuses a search function in a
//! row-evaluated position.

use crate::error::Result;
use crate::functions::registry::FunctionRegistry;
use crate::types::{
    CtePlan, DocumentIndexLookupPlan, HybridSearchPlan, HybridSearchTriplePlan, KvInsertPlan,
    LateralLoopPlan, LateralTopKPlan, MergePlan, RangeScanPlan, RecursiveScanPlan, TextSearchPlan,
    TimeseriesScanPlan, UpsertPlan, VectorPrimaryDeletePlan, VectorPrimaryInsertPlan,
    VectorPrimaryUpdatePlan,
};
use crate::types::{MergePlanAction, SqlPlan};

/// Refuse `plan` when an index-owned search function sits where the row
/// evaluator runs it.
pub fn refuse_row_scoped_search_functions(
    plan: &SqlPlan,
    functions: &FunctionRegistry,
) -> Result<()> {
    Scope { functions }.plan(plan)
}

pub(super) struct Scope<'a> {
    pub(super) functions: &'a FunctionRegistry,
}

impl Scope<'_> {
    fn plan(&self, plan: &SqlPlan) -> Result<()> {
        match plan {
            SqlPlan::Scan {
                filters,
                projection,
                sort_keys,
                window_functions,
                ..
            }
            | SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan {
                filters,
                projection,
                sort_keys,
                window_functions,
                ..
            }) => {
                self.filters(filters)?;
                self.projection(projection)?;
                self.sort_keys(sort_keys)?;
                self.windows(window_functions)
            }
            SqlPlan::PointGet { projection, .. }
            | SqlPlan::RangeScan(RangeScanPlan { projection, .. }) => self.projection(projection),
            SqlPlan::KvInsert(KvInsertPlan {
                on_conflict_updates,
                ..
            })
            | SqlPlan::Upsert(UpsertPlan {
                on_conflict_updates,
                ..
            })
            | SqlPlan::VectorPrimaryInsert(VectorPrimaryInsertPlan {
                on_conflict_updates,
                ..
            }) => self.assignments(on_conflict_updates),
            SqlPlan::InsertSelect {
                source, column_map, ..
            } => {
                self.plan(source)?;
                self.assignments(column_map)
            }
            SqlPlan::Update {
                assignments,
                filters,
                selection_query,
                ..
            }
            | SqlPlan::VectorPrimaryUpdate(VectorPrimaryUpdatePlan {
                assignments,
                filters,
                selection_query,
                ..
            }) => {
                self.assignments(assignments)?;
                self.filters(filters)?;
                if let Some(sel) = selection_query {
                    self.plan(&sel.query)?;
                }
                Ok(())
            }
            SqlPlan::UpdateFrom {
                source,
                assignments,
                target_filters,
                ..
            } => {
                self.plan(source)?;
                self.assignments(assignments)?;
                self.filters(target_filters)
            }
            SqlPlan::Delete {
                filters,
                selection_query,
                ..
            }
            | SqlPlan::VectorPrimaryDelete(VectorPrimaryDeletePlan {
                filters,
                selection_query,
                ..
            }) => {
                self.filters(filters)?;
                if let Some(sel) = selection_query {
                    self.plan(&sel.query)?;
                }
                Ok(())
            }
            SqlPlan::Join {
                left,
                right,
                condition,
                projection,
                filters,
                ..
            } => {
                self.plan(left)?;
                self.plan(right)?;
                if let Some(condition) = condition {
                    self.expr(condition)?;
                }
                self.projection(projection)?;
                self.filters(filters)
            }
            SqlPlan::Aggregate {
                input,
                group_by,
                aggregates,
                having,
                sort_keys,
                ..
            } => {
                self.plan(input)?;
                self.exprs(group_by)?;
                self.aggregates(aggregates)?;
                self.filters(having)?;
                self.sort_keys(sort_keys)
            }
            SqlPlan::TimeseriesScan(TimeseriesScanPlan {
                aggregates,
                filters,
                having,
                projection,
                sort_keys,
                ..
            }) => {
                self.aggregates(aggregates)?;
                self.filters(filters)?;
                self.filters(having)?;
                self.projection(projection)?;
                self.sort_keys(sort_keys)
            }
            // A search plan serves its own score call as a column; only its
            // residual filters run on the row evaluator.
            SqlPlan::VectorSearch { filters, .. }
            | SqlPlan::SparseSearch { filters, .. }
            | SqlPlan::TextSearch(TextSearchPlan { filters, .. })
            | SqlPlan::HybridSearch(HybridSearchPlan { filters, .. })
            | SqlPlan::HybridSearchTriple(HybridSearchTriplePlan { filters, .. }) => {
                self.filters(filters)
            }
            SqlPlan::SpatialScan {
                attribute_filters, ..
            } => self.filters(attribute_filters),
            SqlPlan::RecursiveScan(RecursiveScanPlan {
                base_filters,
                recursive_filters,
                step,
                ..
            }) => {
                self.filters(base_filters)?;
                self.filters(recursive_filters)?;
                self.filters(&step.filters)
            }
            SqlPlan::Union { inputs, .. } => inputs.iter().try_for_each(|input| self.plan(input)),
            SqlPlan::Intersect { left, right, .. } | SqlPlan::Except { left, right, .. } => {
                self.plan(left)?;
                self.plan(right)
            }
            SqlPlan::Cte(CtePlan { definitions, outer }) => {
                for (_, definition) in definitions {
                    self.plan(definition)?;
                }
                self.plan(outer)
            }
            SqlPlan::Subquery {
                input,
                filters,
                projection,
                window_functions,
                sort_keys,
                ..
            } => {
                self.plan(input)?;
                self.filters(filters)?;
                self.projection(projection)?;
                self.windows(window_functions)?;
                self.sort_keys(sort_keys)
            }
            SqlPlan::Merge(MergePlan {
                source, clauses, ..
            }) => {
                self.plan(source)?;
                for clause in clauses {
                    self.filters(&clause.extra_predicate)?;
                    match &clause.action {
                        MergePlanAction::Update { assignments } => self.assignments(assignments)?,
                        MergePlanAction::Insert { values, .. } => self.exprs(values)?,
                        MergePlanAction::Delete | MergePlanAction::DoNothing => {}
                    }
                }
                Ok(())
            }
            SqlPlan::LateralTopK(LateralTopKPlan {
                outer,
                inner_filters,
                inner_order_by,
                projection,
                join_filters,
                on_subqueries,
                ..
            }) => {
                self.plan(outer)?;
                self.filters(inner_filters)?;
                self.filters(join_filters)?;
                self.on_subqueries(on_subqueries)?;
                self.sort_keys(inner_order_by)?;
                self.projection(projection)
            }
            SqlPlan::LateralLoop(LateralLoopPlan {
                outer,
                inner,
                projection,
                join_filters,
                on_subqueries,
                ..
            }) => {
                self.plan(outer)?;
                self.plan(inner)?;
                self.filters(join_filters)?;
                self.on_subqueries(on_subqueries)?;
                self.projection(projection)
            }
            // No row-evaluated expression: constants, literal-row writes,
            // search plans that carry no residual filter, array statements,
            // and DDL.
            SqlPlan::ConstantResult { .. }
            | SqlPlan::Insert { .. }
            | SqlPlan::Truncate { .. }
            | SqlPlan::TimeseriesIngest { .. }
            | SqlPlan::MultiVectorSearch { .. }
            | SqlPlan::RecursiveValue { .. }
            | SqlPlan::CreateArray { .. }
            | SqlPlan::DropArray { .. }
            | SqlPlan::AlterArray { .. }
            | SqlPlan::InsertArray { .. }
            | SqlPlan::DeleteArray { .. }
            | SqlPlan::ArraySlice { .. }
            | SqlPlan::ArrayAgg { .. }
            | SqlPlan::ArrayElementwise { .. }
            | SqlPlan::ArrayFlush { .. }
            | SqlPlan::ArrayCompact { .. }
            | SqlPlan::VectorPrimaryTruncate { .. }
            | SqlPlan::CreateIndex { .. }
            | SqlPlan::DropIndex { .. } => Ok(()),
        }
    }

    /// Each ON subquery of a LEFT LATERAL is a plan of its own, and its
    /// comparison reads the merged row.
    fn on_subqueries(&self, on_subqueries: &[crate::types::LateralOnSubquery]) -> Result<()> {
        for on in on_subqueries {
            self.plan(&on.plan)?;
            self.filters(&on.filters)?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "scope_tests.rs"]
mod tests;
