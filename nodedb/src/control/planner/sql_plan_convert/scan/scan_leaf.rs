// SPDX-License-Identifier: BUSL-1.1

//! The scan leaves a [`super::row_tail::scan_task`] builds, one per storage
//! engine. Each leaf takes its filters and read time from the SQL scan, and
//! its projection, computed columns, sort and row count from a [`LeafCut`].

use nodedb_physical::physical_plan::{
    ColumnarOp, KvOp, PhysicalPlan, TimeseriesOp, UNBOUNDED_TIME_RANGE,
};
use nodedb_types::{QualifiedCollection, SystemTimeScope};

use super::row_tail::LeafCut;

/// One KV scan. A KV scan emits the full row, so it takes no projection.
pub(super) fn kv_leaf(
    collection: QualifiedCollection,
    filters: Vec<u8>,
    system_time: SystemTimeScope,
    cut: LeafCut,
) -> PhysicalPlan {
    let LeafCut {
        projection: _,
        computed_columns,
        sort_keys,
        limit,
    } = cut;
    PhysicalPlan::Kv(KvOp::Scan {
        collection,
        cursor: Vec::new(),
        count: limit.unwrap_or(usize::MAX),
        filters,
        rls_filters: Vec::new(),
        // The clone-source merge keys tombstone suppression on the row key.
        // The response shaper projects by output schema. Computed columns
        // evaluate per row on the Data Plane.
        projection: Vec::new(),
        computed_columns,
        match_pattern: None,
        sort_keys,
        // Original SQL planner output never carries a clone ceiling.
        // The clone resolver sets it when it delegates to the source.
        surrogate_ceiling: None,
        system_time,
        sync_envelopes: false,
        include_cursor: false,
    })
}

/// One columnar scan. A spatial collection stores its rows in the columnar
/// engine, so its plain scan is this scan too. The rows keep system-time
/// versions, so the scan reads at the statement's system time.
pub(super) fn columnar_leaf(
    collection: QualifiedCollection,
    filters: Vec<u8>,
    system_time: SystemTimeScope,
    valid_at_ms: Option<i64>,
    cut: LeafCut,
) -> PhysicalPlan {
    let LeafCut {
        projection,
        computed_columns,
        sort_keys,
        limit,
    } = cut;
    PhysicalPlan::Columnar(ColumnarOp::Scan {
        collection,
        projection,
        // No LIMIT reads every row under the byte budget.
        limit: limit.unwrap_or(usize::MAX),
        filters,
        rls_filters: Vec::new(),
        sort_keys,
        system_time,
        valid_at_ms,
        prefilter: None,
        computed_columns,
    })
}

/// One raw timeseries scan. `filters` holds the timeseries filter encoding.
pub(super) fn timeseries_leaf(
    collection: QualifiedCollection,
    filters: Vec<u8>,
    system_time: SystemTimeScope,
    valid_at_ms: Option<i64>,
    cut: LeafCut,
) -> PhysicalPlan {
    let LeafCut {
        projection,
        computed_columns,
        sort_keys,
        limit,
    } = cut;
    PhysicalPlan::Timeseries(TimeseriesOp::Scan {
        collection,
        // The time range is derived in the Data Plane, from the query's
        // bounds on the collection's declared TIME_KEY column. Only the
        // core holding the collection knows which column that is.
        // `_ts_system` predicates compare in stored ordinals.
        time_range: UNBOUNDED_TIME_RANGE,
        sort_keys,
        projection,
        limit: limit.unwrap_or(usize::MAX),
        filters,
        bucket_interval_ms: 0,
        group_by: Vec::new(),
        aggregates: Vec::new(),
        gap_fill: String::new(),
        computed_columns,
        rls_filters: Vec::new(),
        system_time,
        valid_at_ms,
        having: Vec::new(),
        tiering: None,
        output_columns: Vec::new(),
    })
}
