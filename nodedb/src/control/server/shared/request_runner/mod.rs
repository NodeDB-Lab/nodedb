// SPDX-License-Identifier: BUSL-1.1

//! Unified sequential multi-statement runner shared by every SQL transport.

pub mod classify;
pub mod error;
pub mod execute;
pub mod render;
pub mod statement;
pub mod unwrap;

pub(crate) use classify::{
    is_discard_all, is_session_reset_statement, statement_opens_implicit_txn, trim_leading_comments,
};
pub(crate) use error::{ErrorPhase, RunnerCause, RunnerError, format_statement_at};
pub(crate) use execute::{
    RequestOutput, RunnerRequest, StatementOutput, run_multi_statement_txn, run_stateless,
};
pub(crate) use render::{
    DmlTagAccumulator, RenderedRequestJson, render_ddl_results_json, render_ddl_table_json,
    render_output_ndjson, render_request_rows_json, render_request_table_json,
};
