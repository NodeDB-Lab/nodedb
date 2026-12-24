// SPDX-License-Identifier: Apache-2.0

//! SqlPlan intermediate representation and supporting types.

mod cacheability;
mod expr_scan;
mod merge_types;
mod returning;
mod row_types;
mod search_cells;
mod search_temporal;
mod valid_interval;
mod variant_name;
mod variants;
mod vector_opts;
mod volatility_scan;

pub use cacheability::PlanCacheEligibility;
pub use expr_scan::{
    contains_sequence_accessor, first_sequence_accessor, projection_is_cp_computed,
    referenced_columns,
};
pub use merge_types::{MergeClauseKind, MergePlanAction, MergePlanClause};
pub use returning::ResolvedReturning;
pub use row_types::{KvInsertIntent, VectorPrimaryInsertIntent, VectorPrimaryRow, WriteRoute};
pub use valid_interval::{ValidInterval, ValidIntervalAssign};
/// Per-family payloads of the larger `SqlPlan` variants.
pub use variants::{
    AlterArrayPlan, ArrayAggPlan, ArrayElementwisePlan, ArraySlicePlan, CreateArrayPlan,
    CreateIndexPlan, CtePlan, DeleteArrayPlan, DmlSelectionQuery, DocumentIndexLookupPlan,
    DropIndexPlan, HybridSearchPlan, HybridSearchTriplePlan, IndexProbe, InsertArrayPlan,
    InsertPlan, KvInsertPlan, LateralLoopPlan, LateralOnKind, LateralOnSubquery, LateralTopKPlan,
    MergePlan, RangeScanPlan, RecursiveScanPlan, RecursiveStep, RecursiveValuePlan,
    TextScoreColumn, TextSearchPlan, TextSearchShape, TimeseriesAggOutput, TimeseriesIngestPlan,
    TimeseriesScanPlan, UpsertPlan, VectorPrimaryDeletePlan, VectorPrimaryInsertPlan,
    VectorPrimaryTruncatePlan, VectorPrimaryUpdatePlan,
};
pub use variants::{DistanceMetric, SqlPlan, TIMESERIES_BUCKET_KEY};
pub use vector_opts::{ArrayPrefilter, IndexPrefilter, VectorAnnOptions, VectorQuantization};
pub use volatility_scan::{expr_calls, expr_is_volatile};
