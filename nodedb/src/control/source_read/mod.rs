// SPDX-License-Identifier: BUSL-1.1

//! Read of the source relation of a Control-Plane orchestrated write
//! (`INSERT ... SELECT`, `MERGE`, `UPDATE ... FROM`).

pub(crate) mod context;
pub(crate) mod pages;
pub(crate) mod query;
pub(crate) mod reader;
pub(crate) mod shape;
pub(crate) mod stage_pages;

pub(crate) use context::SourceReadContext;
pub(crate) use query::run_source_plan;
pub(crate) use reader::SourceReader;
pub(crate) use stage_pages::{
    ClassifyPageInput, StageSourceInput, can_stage_collection_dml_dp, dispatch_classify_page,
    next_stage_id, stage_source_pages, staging_gate_to_error,
};
