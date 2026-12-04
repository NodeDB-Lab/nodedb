// SPDX-License-Identifier: BUSL-1.1

//! Physical plan construction from NDB opcodes.
//!
//! Each engine has its own sub-module with builder functions.
//! `build_plan()` dispatches to the appropriate engine module.

pub(crate) mod columnar;
pub(crate) mod crdt;
mod dispatch;
pub(crate) mod document;
pub(crate) mod document_bulk;
mod document_crdt;
mod document_identity;
mod document_valid_time;
mod generated_gate;
pub(crate) mod graph;
mod helpers;
pub(crate) mod kv;
pub(crate) mod kv_counter;
pub(crate) mod query;
pub(crate) mod rag_fusion;
pub(crate) mod spatial;
pub(crate) mod text;
pub(crate) mod timeseries;
pub(crate) mod vector;
mod vector_filter;
mod vector_row;

pub(crate) use dispatch::build_plan;
pub(super) use helpers::{
    collection_type, declared_primary_key, parse_direction, requested_limit, require_doc_id,
};
