// SPDX-License-Identifier: Apache-2.0

use crate::types::query::EngineType;

use super::SqlPlan;
use super::variants::{
    CtePlan, DocumentIndexLookupPlan, HybridSearchPlan, HybridSearchTriplePlan, InsertPlan,
    KvInsertPlan, LateralLoopPlan, LateralTopKPlan, MergePlan, RangeScanPlan, RecursiveScanPlan,
    TextSearchPlan, TimeseriesIngestPlan, TimeseriesScanPlan, UpsertPlan, VectorPrimaryDeletePlan,
    VectorPrimaryInsertPlan, VectorPrimaryUpdatePlan,
};
use super::volatility_scan::{
    aggregates_volatile, assignments_volatile, expr_is_volatile, filters_volatile,
    merge_clauses_volatile, projection_volatile, sort_keys_volatile, windows_volatile,
};

/// Whether a logical plan may be lowered once and reused from the physical-plan cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanCacheEligibility {
    /// Lowering depends only on schema/catalog descriptors tracked by the cache.
    Cacheable,
    /// Lowering consults mutable row identity, or the plan holds a volatile
    /// expression, and must run for every execution.
    DataDependent,
}

impl PlanCacheEligibility {
    /// Whether the lowered physical tasks may be admitted to the plan cache.
    pub fn is_cacheable(self) -> bool {
        self == Self::Cacheable
    }

    /// Combine two cache-eligibility verdicts (`DataDependent` dominates).
    pub fn combine(self, other: Self) -> Self {
        if self == Self::DataDependent || other == Self::DataDependent {
            Self::DataDependent
        } else {
            Self::Cacheable
        }
    }
}

impl SqlPlan {
    /// Whether this plan (or wrapped CTE outer plan) still holds an unresolved
    /// DML selection subquery.
    pub fn has_unresolved_dml_selection(&self) -> bool {
        match self {
            Self::Update {
                selection_query, ..
            }
            | Self::Delete {
                selection_query, ..
            }
            | Self::VectorPrimaryUpdate(VectorPrimaryUpdatePlan {
                selection_query, ..
            })
            | Self::VectorPrimaryDelete(VectorPrimaryDeletePlan {
                selection_query, ..
            }) => selection_query.is_some(),
            Self::Cte(CtePlan { outer, .. }) => outer.has_unresolved_dml_selection(),
            _ => false,
        }
    }

    /// Classify dependencies that are not represented by descriptor versions.
    ///
    /// Document point operations resolve primary-key bytes to a surrogate while
    /// lowering. That binding can appear after an earlier miss without any
    /// schema-version change, so those physical tasks cannot be cached.
    ///
    /// A plan holding a volatile call is `DataDependent` for the same reason:
    /// the call was evaluated while the plan was built, so caching it would
    /// replay one execution's value into every later one.
    pub fn cache_eligibility(&self) -> PlanCacheEligibility {
        use PlanCacheEligibility::{Cacheable, DataDependent};
        if self.returning().is_some_and(|returning| {
            returning.projection.iter().any(|item| match item {
                crate::types::Projection::Computed { expr, .. }
                | crate::types::Projection::CpComputed { expr, .. } => {
                    super::volatility_scan::expr_is_volatile(expr)
                }
                _ => false,
            })
        }) {
            return DataDependent;
        }

        match self {
            Self::ConstantResult { volatile: true, .. } => DataDependent,
            // A Control-Plane-computed projection entry holds a sequence
            // accessor, which allocates per execution: the lowered tasks
            // must not replay one execution's rows for another.
            Self::Scan {
                filters,
                projection,
                sort_keys,
                window_functions,
                ..
            } if filters_volatile(filters)
                || projection_volatile(projection)
                || sort_keys_volatile(sort_keys)
                || windows_volatile(window_functions) =>
            {
                DataDependent
            }
            Self::PointGet { projection, .. }
            | Self::RangeScan(RangeScanPlan { projection, .. })
            | Self::MultiVectorSearch { projection, .. }
                if projection_volatile(projection) =>
            {
                DataDependent
            }
            Self::DocumentIndexLookup(DocumentIndexLookupPlan {
                filters,
                projection,
                sort_keys,
                window_functions,
                ..
            }) if filters_volatile(filters)
                || projection_volatile(projection)
                || sort_keys_volatile(sort_keys)
                || windows_volatile(window_functions) =>
            {
                DataDependent
            }
            Self::Join {
                condition,
                projection,
                filters,
                ..
            } if condition.as_ref().is_some_and(expr_is_volatile)
                || projection_volatile(projection)
                || filters_volatile(filters) =>
            {
                DataDependent
            }
            Self::TimeseriesScan(TimeseriesScanPlan {
                aggregates,
                filters,
                having,
                projection,
                sort_keys,
                group_keys,
                ..
            }) if aggregates_volatile(aggregates)
                || filters_volatile(filters)
                || filters_volatile(having)
                || projection_volatile(projection)
                || sort_keys_volatile(sort_keys)
                || group_keys.iter().any(expr_is_volatile) =>
            {
                DataDependent
            }
            Self::VectorSearch {
                filters,
                projection,
                ..
            }
            | Self::SparseSearch {
                filters,
                projection,
                ..
            }
            | Self::TextSearch(TextSearchPlan {
                filters,
                projection,
                ..
            })
            | Self::HybridSearch(HybridSearchPlan {
                filters,
                projection,
                ..
            })
            | Self::HybridSearchTriple(HybridSearchTriplePlan {
                filters,
                projection,
                ..
            }) if filters_volatile(filters) || projection_volatile(projection) => DataDependent,
            Self::SpatialScan {
                attribute_filters,
                projection,
                ..
            } if filters_volatile(attribute_filters) || projection_volatile(projection) => {
                DataDependent
            }
            Self::RecursiveScan(RecursiveScanPlan {
                base_filters,
                recursive_filters,
                projection,
                ..
            }) if filters_volatile(base_filters)
                || filters_volatile(recursive_filters)
                || projection_volatile(projection) =>
            {
                DataDependent
            }
            Self::Subquery {
                filters,
                projection,
                window_functions,
                sort_keys,
                ..
            } if filters_volatile(filters)
                || projection_volatile(projection)
                || windows_volatile(window_functions)
                || sort_keys_volatile(sort_keys) =>
            {
                DataDependent
            }
            Self::LateralTopK(LateralTopKPlan {
                inner_projection,
                inner_filters,
                inner_order_by,
                projection,
                join_filters,
                on_subqueries,
                ..
            }) if projection_volatile(inner_projection)
                || filters_volatile(inner_filters)
                || sort_keys_volatile(inner_order_by)
                || projection_volatile(projection)
                || filters_volatile(join_filters)
                || on_subqueries.iter().any(|on| filters_volatile(&on.filters)) =>
            {
                DataDependent
            }
            Self::LateralLoop(LateralLoopPlan {
                projection,
                join_filters,
                on_subqueries,
                ..
            }) if projection_volatile(projection)
                || filters_volatile(join_filters)
                || on_subqueries.iter().any(|on| filters_volatile(&on.filters)) =>
            {
                DataDependent
            }
            Self::Delete { filters, .. }
            | Self::VectorPrimaryDelete(VectorPrimaryDeletePlan { filters, .. })
                if filters_volatile(filters) =>
            {
                DataDependent
            }
            Self::Update {
                assignments,
                filters,
                ..
            }
            | Self::VectorPrimaryUpdate(VectorPrimaryUpdatePlan {
                assignments,
                filters,
                ..
            }) if assignments_volatile(assignments) || filters_volatile(filters) => DataDependent,
            Self::KvInsert(KvInsertPlan {
                on_conflict_updates,
                ..
            })
            | Self::Upsert(UpsertPlan {
                on_conflict_updates,
                ..
            })
            | Self::VectorPrimaryInsert(VectorPrimaryInsertPlan {
                on_conflict_updates,
                ..
            }) if assignments_volatile(on_conflict_updates) => DataDependent,
            Self::Aggregate {
                group_by,
                aggregates,
                having,
                sort_keys,
                ..
            } if group_by.iter().any(expr_is_volatile)
                || aggregates_volatile(aggregates)
                || filters_volatile(having)
                || sort_keys_volatile(sort_keys) =>
            {
                DataDependent
            }
            Self::InsertSelect { column_map, .. } if assignments_volatile(column_map) => {
                DataDependent
            }
            Self::UpdateFrom {
                assignments,
                target_filters,
                ..
            } if assignments_volatile(assignments) || filters_volatile(target_filters) => {
                DataDependent
            }
            Self::Merge(MergePlan { clauses, .. }) if merge_clauses_volatile(clauses) => {
                DataDependent
            }
            Self::Insert(InsertPlan {
                volatile_defaults: true,
                ..
            })
            | Self::Upsert(UpsertPlan {
                volatile_defaults: true,
                ..
            })
            | Self::TimeseriesIngest(TimeseriesIngestPlan {
                volatile_defaults: true,
                ..
            })
            | Self::KvInsert(KvInsertPlan {
                volatile_defaults: true,
                ..
            })
            | Self::VectorPrimaryInsert(VectorPrimaryInsertPlan {
                volatile_defaults: true,
                ..
            })
            | Self::Update {
                volatile_defaults: true,
                ..
            }
            | Self::VectorPrimaryUpdate(VectorPrimaryUpdatePlan {
                volatile_defaults: true,
                ..
            }) => DataDependent,
            Self::Update {
                selection_query: Some(_),
                ..
            }
            | Self::Delete {
                selection_query: Some(_),
                ..
            }
            | Self::VectorPrimaryUpdate(VectorPrimaryUpdatePlan {
                selection_query: Some(_),
                ..
            })
            | Self::VectorPrimaryDelete(VectorPrimaryDeletePlan {
                selection_query: Some(_),
                ..
            }) => DataDependent,
            Self::PointGet {
                engine: EngineType::DocumentSchemaless | EngineType::DocumentStrict,
                ..
            } => DataDependent,
            Self::Update {
                engine,
                target_keys,
                ..
            }
            | Self::Delete {
                engine,
                target_keys,
                ..
            } if !target_keys.is_empty()
                && matches!(
                    engine,
                    EngineType::DocumentSchemaless | EngineType::DocumentStrict
                ) =>
            {
                DataDependent
            }
            // A point-key delete or update binds its surrogates while the plan
            // is lowered, from the catalog state of that moment.
            Self::VectorPrimaryDelete(VectorPrimaryDeletePlan { target_keys, .. })
            | Self::VectorPrimaryUpdate(VectorPrimaryUpdatePlan { target_keys, .. })
                if !target_keys.is_empty() =>
            {
                DataDependent
            }
            Self::InsertSelect { source, .. }
            | Self::UpdateFrom { source, .. }
            | Self::Aggregate { input: source, .. }
            | Self::Merge(MergePlan { source, .. }) => source.cache_eligibility(),
            Self::Join { left, right, .. }
            | Self::Intersect { left, right, .. }
            | Self::Except { left, right, .. } => {
                left.cache_eligibility().combine(right.cache_eligibility())
            }
            Self::Union { inputs, .. } => inputs.iter().fold(Cacheable, |eligibility, input| {
                eligibility.combine(input.cache_eligibility())
            }),
            Self::Cte(CtePlan { definitions, outer }) => definitions
                .iter()
                .fold(outer.cache_eligibility(), |eligibility, (_, plan)| {
                    eligibility.combine(plan.cache_eligibility())
                }),
            Self::Subquery { input, .. } => input.cache_eligibility(),
            Self::LateralTopK(LateralTopKPlan {
                outer,
                on_subqueries,
                ..
            }) => on_subqueries
                .iter()
                .fold(outer.cache_eligibility(), |eligibility, on| {
                    eligibility.combine(on.plan.cache_eligibility())
                }),
            Self::LateralLoop(LateralLoopPlan {
                outer,
                inner,
                on_subqueries,
                ..
            }) => on_subqueries.iter().fold(
                outer.cache_eligibility().combine(inner.cache_eligibility()),
                |eligibility, on| eligibility.combine(on.plan.cache_eligibility()),
            ),
            Self::ConstantResult { .. }
            | Self::Scan { .. }
            | Self::PointGet { .. }
            | Self::DocumentIndexLookup { .. }
            | Self::RangeScan { .. }
            | Self::Insert { .. }
            | Self::KvInsert { .. }
            | Self::Upsert { .. }
            | Self::Update { .. }
            | Self::Delete { .. }
            | Self::Truncate { .. }
            | Self::TimeseriesScan { .. }
            | Self::TimeseriesIngest { .. }
            | Self::VectorSearch { .. }
            | Self::MultiVectorSearch { .. }
            | Self::SparseSearch { .. }
            | Self::TextSearch { .. }
            | Self::HybridSearch { .. }
            | Self::HybridSearchTriple { .. }
            | Self::SpatialScan { .. }
            | Self::RecursiveScan { .. }
            | Self::RecursiveValue { .. }
            | Self::CreateArray { .. }
            | Self::DropArray { .. }
            | Self::AlterArray { .. }
            | Self::InsertArray { .. }
            | Self::DeleteArray { .. }
            | Self::ArraySlice { .. }
            | Self::ArrayAgg { .. }
            | Self::ArrayElementwise { .. }
            | Self::ArrayFlush { .. }
            | Self::ArrayCompact { .. }
            | Self::VectorPrimaryInsert { .. }
            | Self::VectorPrimaryDelete { .. }
            | Self::VectorPrimaryTruncate { .. }
            | Self::VectorPrimaryUpdate { .. }
            | Self::CreateIndex { .. }
            | Self::DropIndex { .. } => Cacheable,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types_expr::SqlValue;

    fn point_get(engine: EngineType) -> SqlPlan {
        SqlPlan::PointGet {
            collection: "docs".into(),
            alias: None,
            engine,
            key_column: "id".into(),
            key_value: SqlValue::String("k".into()),
            projection: Vec::new(),
        }
    }

    fn update(engine: EngineType, target_keys: Vec<SqlValue>) -> SqlPlan {
        SqlPlan::Update {
            collection: "docs".into(),
            engine,
            assignments: Vec::new(),
            valid_time: Default::default(),
            filters: Vec::new(),
            target_keys,
            returning: None,
            volatile_defaults: false,
            selection_query: None,
        }
    }

    fn delete(engine: EngineType, target_keys: Vec<SqlValue>) -> SqlPlan {
        SqlPlan::Delete {
            returning: None,
            collection: "docs".into(),
            engine,
            filters: Vec::new(),
            target_keys,
            selection_query: None,
            limit: None,
        }
    }

    #[test]
    fn document_point_get_is_data_dependent() {
        assert_eq!(
            point_get(EngineType::DocumentStrict).cache_eligibility(),
            PlanCacheEligibility::DataDependent
        );
    }

    #[test]
    fn key_value_point_get_is_cacheable() {
        assert_eq!(
            point_get(EngineType::KeyValue).cache_eligibility(),
            PlanCacheEligibility::Cacheable
        );
    }

    #[test]
    fn document_point_update_is_data_dependent() {
        assert_eq!(
            update(
                EngineType::DocumentSchemaless,
                vec![SqlValue::String("k".into())]
            )
            .cache_eligibility(),
            PlanCacheEligibility::DataDependent
        );
    }

    #[test]
    fn document_predicate_update_is_cacheable() {
        assert_eq!(
            update(EngineType::DocumentStrict, Vec::new()).cache_eligibility(),
            PlanCacheEligibility::Cacheable
        );
    }

    #[test]
    fn document_point_delete_is_data_dependent() {
        assert_eq!(
            delete(
                EngineType::DocumentStrict,
                vec![SqlValue::String("k".into())]
            )
            .cache_eligibility(),
            PlanCacheEligibility::DataDependent
        );
    }

    #[test]
    fn cp_computed_projection_is_data_dependent() {
        use crate::types::query::Projection;
        use crate::types_expr::SqlExpr;
        let cp = Projection::CpComputed {
            expr: SqlExpr::Function {
                name: "nextval".into(),
                args: vec![SqlExpr::Literal(SqlValue::String("s".into()))],
                distinct: false,
            },
            alias: "nextval".into(),
        };
        let scan = |projection: Vec<Projection>| SqlPlan::Scan {
            collection: "docs".into(),
            alias: None,
            engine: EngineType::KeyValue,
            filters: Vec::new(),
            projection,
            sort_keys: Vec::new(),
            limit: None,
            offset: 0,
            distinct: false,
            window_functions: Vec::new(),
            temporal: crate::temporal::TemporalScope::default(),
        };
        assert_eq!(
            scan(vec![Projection::Column("id".into()), cp.clone()]).cache_eligibility(),
            PlanCacheEligibility::DataDependent
        );
        assert_eq!(
            scan(vec![Projection::Column("id".into())]).cache_eligibility(),
            PlanCacheEligibility::Cacheable
        );
        let wrapped = SqlPlan::Subquery {
            input: Box::new(scan(Vec::new())),
            filters: Vec::new(),
            projection: vec![cp],
            window_functions: Vec::new(),
            sort_keys: Vec::new(),
            offset: 0,
            distinct: false,
            limit: None,
        };
        assert_eq!(
            wrapped.cache_eligibility(),
            PlanCacheEligibility::DataDependent
        );
    }

    #[test]
    fn nested_point_dependency_propagates() {
        let plan = SqlPlan::Cte(CtePlan {
            definitions: vec![("selected".into(), point_get(EngineType::DocumentStrict))],
            outer: Box::new(point_get(EngineType::KeyValue)),
        });
        assert_eq!(
            plan.cache_eligibility(),
            PlanCacheEligibility::DataDependent
        );
    }
}
