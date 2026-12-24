// SPDX-License-Identifier: BUSL-1.1

//! Statement-time execution of in-transaction point writes by STAGING them
//! into the per-transaction overlay.
//!
//! A point write issued inside a `BEGIN..COMMIT` block is evaluated here
//! against BASE ∪ OVERLAY: constraint violations surface immediately (at the
//! statement, not deferred to COMMIT), the real affected-row count is
//! computed, and the resulting encoded body (or a tombstone) is recorded in
//! the overlay so a later same-transaction read-modify-write observes it. The
//! write is NOT made durable here — COMMIT resolves the overlay into the
//! transaction's redo record, and the redo install remains the sole durable
//! apply.

mod body;
mod constraint;
mod context;
mod dispatch;
mod judged_stage;
mod plan_staging;
mod stage_array;
mod stage_batch_document;
mod stage_bulk_delete;
mod stage_bulk_dispatch;
mod stage_bulk_update;
mod stage_columnar;
mod stage_columnar_admission;
mod stage_columnar_base_key;
mod stage_columnar_dml;
mod stage_columnar_family;
mod stage_columnar_moved_rows;
mod stage_columnar_overlay;
mod stage_columnar_resolve;
mod stage_columnar_resolved_dml;
mod stage_columnar_returning;
mod stage_columnar_schema;
mod stage_crdt;
mod stage_current_body;
mod stage_document_batch;
mod stage_graph;
mod stage_kv;
mod stage_kv_atomic;
mod stage_kv_batch;
mod stage_kv_conflict;
mod stage_kv_counter;
mod stage_kv_ctx;
mod stage_kv_delete;
mod stage_kv_predicate;
mod stage_kv_transfer;
mod stage_kv_transfer_item;
mod stage_kv_ttl;
mod stage_kv_ttl_carry;
mod stage_point_document;
mod stage_returning;
mod stage_rls;
mod stage_row_limit;
mod stage_shared;
mod stage_spatial;
mod stage_srid;
mod stage_timeseries;
mod stage_timeseries_canonical;
mod stage_timeseries_ilp;
mod stage_timeseries_now;
mod stage_truncate;
mod stage_upsert;
mod stage_valid;
mod stage_vector;
mod stage_vector_targets;
mod stage_vectors;
mod staged_ts_body;

pub(in crate::data::executor) use body::{StagedUpdateInput, stored_row_identity};
pub(in crate::data::executor) use constraint::StagedStatement;
pub(in crate::data::executor) use context::StageCtx;
pub(in crate::data::executor) use stage_bulk_delete::StageBulkDeleteParams;
pub(in crate::data::executor) use stage_bulk_update::StageBulkUpdateParams;
pub(in crate::data::executor) use stage_columnar::StageColumnarInsertParams;
pub(in crate::data::executor) use stage_columnar_dml::{
    StageColumnarDeleteParams, StageColumnarUpdateParams,
};
pub(in crate::data::executor) use stage_columnar_resolved_dml::{
    StageColumnarResolvedDeleteParams, StageColumnarResolvedUpdateParams,
};
pub(in crate::data::executor) use stage_document_batch::{
    StageBalanceDeltaParams, StageBatchInsertParams,
};
pub(in crate::data::executor) use stage_graph::GRAPH_LABEL_COLL_KEY;
pub(in crate::data::executor) use stage_kv::{kv_row_identity, unhex_key};
#[cfg(test)]
pub(in crate::data::executor) use stage_kv_ttl::StageKvTtlTarget;
pub(in crate::data::executor) use stage_spatial::StageSpatialInsertParams;
pub(in crate::data::executor) use stage_timeseries::StageTimeseriesInsertParams;
