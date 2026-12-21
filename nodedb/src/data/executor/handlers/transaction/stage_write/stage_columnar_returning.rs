// SPDX-License-Identifier: BUSL-1.1

//! `RETURNING` response assembly and empty-collection guard for staged columnar DML.
//!
//! Shared between [`super::stage_columnar_dml`] and
//! [`super::stage_columnar_resolved_dml`] so staged `ColumnarOp::{Update, Delete}`
//! and `ResolvedUpdate` / `ResolvedDelete` emit the exact `StagedReturningReply`
//! (with post-update or pre-delete row images and `rls_filters` applied) that
//! `staging_gate` expects, and registered empty collections yield zero rows.

use nodedb_types::Value;
use nodedb_types::columnar::ColumnarSchema;

use super::stage_returning::StageReturning;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_write::row_values_to_user_object;
use crate::data::executor::handlers::returning_rows::build_rows_payload;
use crate::data::executor::response_codec;
use crate::data::executor::response_codec::StagedReturningReply;
use crate::data::executor::task::ExecutionTask;
use crate::types::{DatabaseId, TenantId};

impl CoreLoop {
    /// True when `coll_key` is registered in `doc_configs` but no row has
    /// initialized its `MutationEngine` yet. A registered collection with no
    /// engine holds zero committed or staged rows because `stage_columnar_insert`
    /// initializes the engine before staging any row.
    pub(super) fn is_empty_registered_columnar(
        &self,
        coll_key: &(DatabaseId, TenantId, String),
    ) -> bool {
        !self.columnar_engines.contains_key(coll_key) && self.doc_configs.contains_key(coll_key)
    }

    /// Encode the response of a staged columnar DML statement:
    /// `StagedReturningReply` when `returning` is set, else `{"affected": N}`.
    pub(super) fn stage_columnar_dml_outcome(
        &self,
        task: &ExecutionTask,
        affected: usize,
        returning: Option<StageReturning<'_>>,
        schema: Option<&ColumnarSchema>,
        rows: &[Vec<Value>],
    ) -> Response {
        let Some(returning) = returning else {
            return match response_codec::encode_json_as_msgpack(
                &serde_json::json!({ "affected": affected }),
            ) {
                Ok(payload) => self.response_with_payload(task, payload),
                Err(e) => self.response_error(task, ErrorCode::from(e)),
            };
        };
        let docs: Vec<Value> = match schema {
            Some(schema) => rows
                .iter()
                .map(|row| row_values_to_user_object(schema, row))
                .collect(),
            None => Vec::new(),
        };
        let reply = build_rows_payload(
            returning.spec,
            returning.rls_filters,
            &docs,
            &self.crs_context(),
        )
        .and_then(|rows_bytes| {
            zerompk::to_msgpack_vec(&StagedReturningReply {
                affected: affected as u64,
                rows: rows_bytes,
            })
            .map_err(|error| crate::Error::Codec {
                detail: format!("staged columnar RETURNING reply: {error}"),
            })
        });
        match reply {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!("RETURNING encode: {e}"),
                },
            ),
        }
    }
}

#[cfg(test)]
#[path = "stage_columnar_returning_tests.rs"]
mod tests;
