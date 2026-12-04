// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral graph-overlay DDL family: GRAPH INSERT/DELETE EDGE,
//! GRAPH LABEL/UNLABEL, GRAPH TRAVERSE/NEIGHBORS/PATH, GRAPH ALGO,
//! GRAPH RAG FUSION, and SHOW GRAPH STATS.
//!
//! Handlers build [`DdlResult`](super::super::result::DdlResult) directly and
//! carry no pgwire types. Each consumes already-parsed typed fields from
//! `nodedb_sql::ddl_ast::statement::GraphStmt`; raw-SQL tokenising lives in
//! `nodedb-sql::ddl_ast::graph_parse`.

pub mod algo;
pub mod dispatch;
pub mod edge;
pub mod edge_delete;
pub mod edge_insert;
mod edge_parse;
mod edge_rls;
mod edge_stage;
mod edge_unit;
pub mod rag_fusion;
pub mod response;
pub mod stats;
pub mod support;
pub mod traverse;

pub use dispatch::dispatch_graph;

pub(crate) use response::GRAPH_RESULT_COLUMNS;
pub(crate) use stats::{GRAPH_STATS_COMPACT_COLUMNS, GRAPH_STATS_VERBOSE_COLUMNS};
