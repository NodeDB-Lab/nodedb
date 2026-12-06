// SPDX-License-Identifier: BUSL-1.1

//! `RETURNING` for columnar writes.

use super::project::build_rows_payload;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_write;
use crate::data::executor::response_codec;
use crate::data::executor::task::ExecutionTask;
use nodedb_physical::physical_plan::ReturningSpec;
use nodedb_types::Value;

impl CoreLoop {
    /// Answer a columnar DML statement: its `RETURNING` rows projected from
    /// `rows` when `returning` is set, or `{"affected": affected}` otherwise.
    pub(in crate::data::executor) fn columnar_dml_response(
        &self,
        task: &ExecutionTask,
        affected: u64,
        returning: Option<&ReturningSpec>,
        rls_filters: &[u8],
        schema: Option<&nodedb_types::columnar::ColumnarSchema>,
        rows: &[Vec<Value>],
    ) -> Response {
        let Some(spec) = returning else {
            let result = serde_json::json!({ "affected": affected });
            return match response_codec::encode_json_as_msgpack(&result) {
                Ok(payload) => self.response_with_payload(task, payload),
                Err(e) => self.response_error(task, ErrorCode::from(e)),
            };
        };
        let docs: Vec<Value> = match schema {
            Some(schema) => rows
                .iter()
                .map(|row| columnar_write::row_values_to_user_object(schema, row))
                .collect(),
            None => Vec::new(),
        };
        match build_rows_payload(spec, rls_filters, &docs, &self.crs_context()) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!("RETURNING encode: {e}"),
                },
            ),
        }
    }

    /// Build a columnar write's `RETURNING` response from the rows it stored.
    /// A columnar row is `Vec<Value>` in schema order, assembled by
    /// `row_values_to_object` — the same builder the WHERE evaluator and RLS
    /// write gate use, so output can't drift from what `SELECT` reports.
    pub(in crate::data::executor) fn columnar_stored_returning_response(
        &self,
        task: &ExecutionTask,
        spec: &ReturningSpec,
        rls_filters: &[u8],
        schema: &nodedb_types::columnar::ColumnarSchema,
        rows: &[Vec<nodedb_types::Value>],
    ) -> Response {
        self.columnar_dml_response(
            task,
            rows.len() as u64,
            Some(spec),
            rls_filters,
            Some(schema),
            rows,
        )
    }
}
