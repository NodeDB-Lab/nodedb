// SPDX-License-Identifier: Apache-2.0

//! Parameter structs for [`super::trait_def::PlanVisitor`] methods whose
//! `SqlPlan` variant carries enough fields to exceed clippy's
//! `too_many_arguments` threshold. Each struct bundles one method's
//! parameters (minus `&mut self`) so the trait method itself stays under
//! the arg-count cap while still exposing every field to implementors.

use crate::temporal::TemporalScope;
use crate::types::SqlPlan;
use crate::types::filter::Filter;
use crate::types::plan::{
    ArrayPrefilter, IndexPrefilter, IndexProbe, MergePlanClause, TextScoreColumn, TextSearchShape,
    TimeseriesAggOutput, ValidInterval, ValidIntervalAssign, VectorAnnOptions,
    VectorPrimaryInsertIntent, VectorPrimaryRow, WriteRoute,
};
use crate::types::query::{
    AggregateExpr, EngineType, JoinType, Projection, SortKey, SpatialPredicate, WindowSpec,
};
use crate::types_array::{
    ArrayAttrAst, ArrayAttrMetaAlter, ArrayCellOrderAst, ArrayDimAst, ArrayGeorefAlter,
    ArrayGeorefAst, ArrayReducerAst, ArraySliceAst, ArrayTileOrderAst, ArrayZoneAst,
};
use crate::types_expr::{SqlExpr, SqlPayloadAtom, SqlValue};
use nodedb_types::vector_distance::DistanceMetric;

/// Parameters for [`super::trait_def::PlanVisitor::scan`].
pub struct ScanVisitArgs<'a> {
    pub collection: &'a str,
    pub alias: Option<&'a str>,
    pub engine: EngineType,
    pub filters: &'a [Filter],
    pub projection: &'a [Projection],
    pub sort_keys: &'a [SortKey],
    pub limit: Option<usize>,
    pub offset: usize,
    pub distinct: bool,
    pub window_functions: &'a [WindowSpec],
    pub temporal: &'a TemporalScope,
}

/// Parameters for [`super::trait_def::PlanVisitor::subquery`].
pub struct SubqueryVisitArgs<'a> {
    pub input: &'a SqlPlan,
    pub filters: &'a [Filter],
    pub projection: &'a [Projection],
    pub window_functions: &'a [WindowSpec],
    pub sort_keys: &'a [SortKey],
    pub offset: usize,
    pub distinct: bool,
    pub limit: Option<usize>,
}

/// Parameters for [`super::trait_def::PlanVisitor::document_index_lookup`].
pub struct DocumentIndexLookupVisitArgs<'a> {
    pub collection: &'a str,
    pub alias: Option<&'a str>,
    pub engine: EngineType,
    pub field: &'a str,
    pub value: &'a SqlValue,
    pub also: &'a [IndexProbe],
    pub filters: &'a [Filter],
    pub projection: &'a [Projection],
    pub sort_keys: &'a [SortKey],
    pub limit: Option<usize>,
    pub offset: usize,
    pub distinct: bool,
    pub window_functions: &'a [WindowSpec],
    pub case_insensitive: bool,
    pub temporal: &'a TemporalScope,
}

/// Parameters for [`super::trait_def::PlanVisitor::insert`].
pub struct InsertVisitArgs<'a> {
    pub returning: Option<&'a crate::types::ResolvedReturning>,
    pub collection: &'a str,
    pub engine: EngineType,
    /// The lowering these rows take, decided by the engine's `EngineRules`.
    pub route: WriteRoute,
    pub rows: &'a [Vec<(String, SqlValue)>],
    /// The valid-time interval of each row, one entry per row in row order.
    pub valid_time: &'a [Option<ValidInterval>],
    pub if_absent: bool,
    pub column_schema: &'a [(String, String)],
    pub primary_key: Option<&'a str>,
}

/// Parameters for [`super::trait_def::PlanVisitor::upsert`].
pub struct UpsertVisitArgs<'a> {
    pub returning: Option<&'a crate::types::ResolvedReturning>,
    pub collection: &'a str,
    pub engine: EngineType,
    /// The lowering these rows take, decided by the engine's `EngineRules`.
    pub route: WriteRoute,
    pub rows: &'a [Vec<(String, SqlValue)>],
    /// The valid-time interval of each row, one entry per row in row order.
    pub valid_time: &'a [Option<ValidInterval>],
    pub on_conflict_updates: &'a [(String, SqlExpr)],
    /// The valid-time change `DO UPDATE SET` makes to the existing row.
    pub on_conflict_valid_time: ValidIntervalAssign,
    pub column_schema: &'a [(String, String)],
    pub primary_key: Option<&'a str>,
}

/// Parameters for [`super::trait_def::PlanVisitor::update`].
pub struct UpdateVisitArgs<'a> {
    pub collection: &'a str,
    pub engine: EngineType,
    pub assignments: &'a [(String, SqlExpr)],
    /// The valid-time change of the SET clause, apart from `assignments`.
    pub valid_time: ValidIntervalAssign,
    pub filters: &'a [Filter],
    pub target_keys: &'a [SqlValue],
    pub returning: Option<&'a crate::types::ResolvedReturning>,
}

/// Parameters for [`super::trait_def::PlanVisitor::update_from`].
pub struct UpdateFromVisitArgs<'a> {
    pub collection: &'a str,
    pub engine: EngineType,
    pub source: &'a SqlPlan,
    pub source_alias: &'a str,
    pub target_join_col: &'a str,
    pub source_join_col: &'a str,
    pub assignments: &'a [(String, SqlExpr)],
    pub target_filters: &'a [Filter],
    pub returning: Option<&'a crate::types::ResolvedReturning>,
}

/// Parameters for [`super::trait_def::PlanVisitor::join`].
pub struct JoinVisitArgs<'a> {
    pub left: &'a SqlPlan,
    pub right: &'a SqlPlan,
    pub on: &'a [(String, String)],
    pub join_type: JoinType,
    pub condition: Option<&'a SqlExpr>,
    pub limit: Option<usize>,
    pub projection: &'a [Projection],
    pub filters: &'a [Filter],
}

/// Parameters for [`super::trait_def::PlanVisitor::aggregate`].
pub struct AggregateVisitArgs<'a> {
    pub input: &'a SqlPlan,
    pub group_by: &'a [SqlExpr],
    pub aggregates: &'a [AggregateExpr],
    pub having: &'a [Filter],
    pub limit: usize,
    pub grouping_sets: Option<&'a [Vec<usize>]>,
    pub sort_keys: &'a [SortKey],
    /// SELECT-list output alias of each GROUP BY key, parallel to `group_by`.
    /// Empty, or a `None` entry, keeps the key's own row name.
    pub group_by_aliases: &'a [Option<String>],
}

/// Parameters for [`super::trait_def::PlanVisitor::timeseries_scan`].
pub struct TimeseriesScanVisitArgs<'a> {
    pub collection: &'a str,
    pub time_range: (i64, i64),
    pub bucket_interval_ms: i64,
    pub group_by: &'a [String],
    pub aggregates: &'a [AggregateExpr],
    pub filters: &'a [Filter],
    /// HAVING predicates over the finalized group rows.
    pub having: &'a [Filter],
    pub projection: &'a [Projection],
    pub gap_fill: &'a str,
    pub limit: usize,
    pub sort_keys: &'a [SortKey],
    pub tiered: bool,
    pub temporal: &'a TemporalScope,
    /// SELECT-list output columns of an aggregating scan. Empty on a raw scan.
    pub output: &'a [TimeseriesAggOutput],
}

/// Parameters for [`super::trait_def::PlanVisitor::vector_search`].
pub struct VectorSearchVisitArgs<'a> {
    pub collection: &'a str,
    pub field: &'a str,
    pub query_vector: &'a [f32],
    pub top_k: Option<usize>,
    pub ef_search: usize,
    pub metric: Option<DistanceMetric>,
    pub filters: &'a [Filter],
    pub array_prefilter: Option<&'a ArrayPrefilter>,
    /// Equality on a secondary-indexed field the search ranks among.
    pub index_prefilter: Option<&'a IndexPrefilter>,
    pub ann_options: &'a VectorAnnOptions,
    pub skip_payload_fetch: bool,
    pub payload_filters: &'a [SqlPayloadAtom],
    /// Primary keys the search ranks among. `None`: every row.
    pub pk_prefilter: Option<&'a [SqlValue]>,
    /// The system time the search reads at.
    pub temporal: &'a TemporalScope,
}

/// Parameters for [`super::trait_def::PlanVisitor::text_search`].
pub struct TextSearchVisitArgs<'a> {
    pub collection: &'a str,
    pub shape: &'a TextSearchShape,
    /// Residual WHERE predicates, applied before ranking.
    pub filters: &'a [Filter],
    /// Score columns the SELECT list or ORDER BY reads.
    pub scores: &'a [TextScoreColumn],
    /// The system time the search reads at.
    pub temporal: &'a TemporalScope,
}

/// Parameters for [`super::trait_def::PlanVisitor::hybrid_search`].
pub struct HybridSearchVisitArgs<'a> {
    pub collection: &'a str,
    pub vector_field: &'a str,
    pub query_vector: &'a [f32],
    /// `None` for `bm25_score(*, q)`: the whole-document index.
    pub text_field: Option<&'a str>,
    pub query_text: &'a str,
    /// Residual WHERE predicates, applied to both legs before fusion.
    pub filters: &'a [Filter],
    pub top_k: usize,
    pub ef_search: usize,
    pub vector_weight: f32,
    pub mode: nodedb_types::text_search::QueryMode,
    pub fuzzy: bool,
    pub score_alias: Option<&'a str>,
    /// The system time the search reads at.
    pub temporal: &'a TemporalScope,
}

/// Parameters for [`super::trait_def::PlanVisitor::hybrid_search_triple`].
pub struct HybridSearchTripleVisitArgs<'a> {
    pub collection: &'a str,
    pub vector_field: &'a str,
    pub query_vector: &'a [f32],
    /// `None` for `bm25_score(*, q)`: the whole-document index.
    pub text_field: Option<&'a str>,
    pub query_text: &'a str,
    /// Residual WHERE predicates, applied to every leg before fusion.
    pub filters: &'a [Filter],
    pub graph_seed_id: &'a str,
    pub graph_depth: usize,
    pub graph_edge_label: Option<&'a str>,
    pub top_k: usize,
    pub ef_search: usize,
    pub mode: nodedb_types::text_search::QueryMode,
    pub fuzzy: bool,
    pub rrf_k: (f64, f64, f64),
    pub score_alias: Option<&'a str>,
    /// The system time the search reads at.
    pub temporal: &'a TemporalScope,
}

/// Parameters for [`super::trait_def::PlanVisitor::spatial_scan`].
pub struct SpatialScanVisitArgs<'a> {
    pub collection: &'a str,
    pub field: &'a str,
    pub predicate: &'a SpatialPredicate,
    pub query_geometry: &'a nodedb_types::geometry::SridGeometry,
    pub distance_meters: f64,
    pub attribute_filters: &'a [Filter],
    pub limit: usize,
    pub projection: &'a [Projection],
    /// The system time the scan reads at.
    pub temporal: &'a TemporalScope,
}

/// Parameters for [`super::trait_def::PlanVisitor::recursive_scan`].
pub struct RecursiveScanVisitArgs<'a> {
    pub collection: &'a str,
    pub base_filters: &'a [Filter],
    pub recursive_filters: &'a [Filter],
    pub join_link: Option<&'a (String, String)>,
    pub max_iterations: usize,
    pub distinct: bool,
    pub limit: usize,
}

/// Parameters for [`super::trait_def::PlanVisitor::recursive_value`].
pub struct RecursiveValueVisitArgs<'a> {
    pub cte_name: &'a str,
    pub columns: &'a [String],
    pub init_exprs: &'a [String],
    pub step_exprs: &'a [String],
    pub condition: Option<&'a str>,
    pub max_depth: usize,
    pub distinct: bool,
}

/// Parameters for [`super::trait_def::PlanVisitor::create_array`].
pub struct CreateArrayVisitArgs<'a> {
    pub name: &'a str,
    pub dims: &'a [ArrayDimAst],
    pub attrs: &'a [ArrayAttrAst],
    pub tile_extents: &'a [i64],
    pub cell_order: ArrayCellOrderAst,
    pub tile_order: ArrayTileOrderAst,
    pub georef: Option<&'a ArrayGeorefAst>,
    pub prefix_bits: u8,
    pub audit_retain_ms: Option<u64>,
    pub minimum_audit_retain_ms: Option<u64>,
}

/// Parameters for [`super::trait_def::PlanVisitor::alter_array`].
pub struct AlterArrayVisitArgs<'a> {
    pub name: &'a str,
    /// `None` = unchanged, `Some(None)` = unregister, `Some(Some(v))` = set.
    pub audit_retain_ms: Option<Option<i64>>,
    pub minimum_audit_retain_ms: Option<u64>,
    /// Georef change. `None` = georef unchanged.
    pub georef: Option<&'a ArrayGeorefAlter>,
    /// Attr metadata change. `None` = unchanged.
    pub attr_meta: Option<&'a ArrayAttrMetaAlter>,
}

/// Parameters for [`super::trait_def::PlanVisitor::array_slice`].
pub struct ArraySliceVisitArgs<'a> {
    pub name: &'a str,
    /// Coordinate box the slice reads. No dim range = the whole array.
    pub slice: &'a ArraySliceAst,
    /// Attribute names. Empty = all attrs.
    pub attr_projection: &'a [String],
    /// Maximum rows returned. `None` = unlimited.
    pub limit: Option<u32>,
    /// Polygon zone inside the box. `None` = the whole box.
    pub zone: Option<&'a ArrayZoneAst>,
    pub temporal: &'a TemporalScope,
    /// Read attrs physically.
    pub physical: bool,
}

/// Parameters for [`super::trait_def::PlanVisitor::array_agg`].
pub struct ArrayAggVisitArgs<'a> {
    pub name: &'a str,
    pub attr: &'a str,
    pub reducer: ArrayReducerAst,
    pub group_by_dim: Option<&'a str>,
    /// Coordinate box the aggregate reads. No dim range = the whole array.
    pub slice: &'a ArraySliceAst,
    /// Polygon zone inside the box. `None` = the whole box.
    pub zone: Option<&'a ArrayZoneAst>,
    pub temporal: &'a TemporalScope,
    /// Reduce physical values.
    pub physical: bool,
}

/// Parameters for [`super::trait_def::PlanVisitor::merge`].
pub struct MergeVisitArgs<'a> {
    pub target: &'a str,
    pub engine: EngineType,
    pub source: &'a SqlPlan,
    pub target_join_col: &'a str,
    pub source_join_col: &'a str,
    pub source_alias: &'a str,
    pub clauses: &'a [MergePlanClause],
    pub returning: Option<&'a crate::types::ResolvedReturning>,
}

/// Parameters for [`super::trait_def::PlanVisitor::lateral_top_k`].
pub struct LateralTopKVisitArgs<'a> {
    pub outer: &'a SqlPlan,
    pub outer_alias: Option<&'a str>,
    pub inner_collection: &'a str,
    /// The inner SELECT list, the columns `lateral_alias.*` exposes.
    pub inner_projection: &'a [Projection],
    pub inner_filters: &'a [Filter],
    pub inner_order_by: &'a [SortKey],
    pub inner_limit: usize,
    pub correlation_keys: &'a [(String, String)],
    pub lateral_alias: &'a str,
    pub projection: &'a [Projection],
    pub join_filters: &'a [Filter],
    /// The ON subqueries a LEFT join tests per merged row.
    pub on_subqueries: &'a [crate::types::LateralOnSubquery],
    pub left_join: bool,
    pub temporal: crate::temporal::TemporalScope,
}

/// Parameters for [`super::trait_def::PlanVisitor::lateral_loop`].
pub struct LateralLoopVisitArgs<'a> {
    pub outer: &'a SqlPlan,
    pub outer_alias: Option<&'a str>,
    pub inner: &'a SqlPlan,
    pub correlation_predicates: &'a [(String, String)],
    pub lateral_alias: &'a str,
    pub projection: &'a [Projection],
    pub outer_row_cap: usize,
    pub join_filters: &'a [Filter],
    /// The ON subqueries a LEFT join tests per merged row.
    pub on_subqueries: &'a [crate::types::LateralOnSubquery],
    pub left_join: bool,
}

/// Parameters for [`super::trait_def::PlanVisitor::vector_primary_insert`].
pub struct VectorPrimaryInsertVisitArgs<'a> {
    pub returning: Option<&'a crate::types::ResolvedReturning>,
    pub collection: &'a str,
    pub field: &'a str,
    pub quantization: nodedb_types::VectorQuantization,
    pub storage_dtype: nodedb_types::VectorStorageDtype,
    pub payload_indexes: &'a [(String, nodedb_types::PayloadIndexKind)],
    pub rows: &'a [VectorPrimaryRow],
    pub intent: VectorPrimaryInsertIntent,
    pub on_conflict_updates: &'a [(String, SqlExpr)],
    pub primary_key: Option<&'a str>,
}

/// Parameters for [`super::trait_def::PlanVisitor::vector_primary_delete`].
pub struct VectorPrimaryDeleteVisitArgs<'a> {
    pub returning: Option<&'a crate::types::ResolvedReturning>,
    pub collection: &'a str,
    pub field: &'a str,
    pub filters: &'a [Filter],
    pub target_keys: &'a [SqlValue],
    pub primary_key: Option<&'a str>,
}

/// Parameters for [`super::trait_def::PlanVisitor::vector_primary_update`].
pub struct VectorPrimaryUpdateVisitArgs<'a> {
    pub collection: &'a str,
    pub field: &'a str,
    pub quantization: nodedb_types::VectorQuantization,
    pub storage_dtype: nodedb_types::VectorStorageDtype,
    pub payload_indexes: &'a [(String, nodedb_types::PayloadIndexKind)],
    pub new_vector: Option<&'a [f32]>,
    pub assignments: &'a [(String, SqlExpr)],
    pub filters: &'a [Filter],
    pub target_keys: &'a [SqlValue],
    pub returning: Option<&'a crate::types::ResolvedReturning>,
    pub primary_key: Option<&'a str>,
}
