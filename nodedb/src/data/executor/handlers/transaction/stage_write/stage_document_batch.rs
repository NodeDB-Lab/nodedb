// SPDX-License-Identifier: BUSL-1.1

//! Staging for `BatchInsert`, which only a Calvin transaction stages, and
//! `ApplyBalanceDelta`, which a Calvin transaction and an in-transaction
//! `StageWrite` both stage.
//!
//! A multi-shard statement commits through Calvin. Calvin stages every plan
//! into the transaction overlay, and the flush installs the redo record that
//! resolve builds from that overlay. A plan that stages nothing therefore
//! installs nothing.
//!
//! - `BatchInsert` stages each row the way a document `PointInsert` stages
//!   it, as the live batch judges it: a key present in BASE ∪ OVERLAY — an
//!   earlier row of the same page included — is a `unique` violation, or a
//!   skipped row under `if_absent`.
//! - `ApplyBalanceDelta` reads the target row under BASE ∪ OVERLAY, adds the
//!   delta to the balance column, and stages the new row. The arithmetic,
//!   the encoding and the refusals are those of
//!   `CoreLoop::apply_balance_delta`, the live handler's read-modify-write.

use std::str::FromStr;

use nodedb_physical::physical_plan::{ValidTimeBounds, ValidTimeChange, ValidTimeRowMissing};
use nodedb_types::{RowIdentity, StorageKey, Surrogate};
use rust_decimal::Decimal;

use super::context::StageCtx;
use crate::bridge::envelope::{ErrorCode, Response, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::doc_format;
use crate::data::executor::enforcement::materialized_sum::delta::value_to_decimal;
use crate::data::executor::row_shape::sparse_body_to_native_value;
use crate::data::executor::sparse_body_format::SparseBodyFormat;
use crate::data::executor::task::ExecutionTask;
use crate::types::{TenantId, TxnId};

/// Inputs for [`CoreLoop::stage_document_batch_insert`].
pub(in crate::data::executor) struct StageBatchInsertParams<'a> {
    pub task: &'a ExecutionTask,
    pub tid: u64,
    pub txn_id: TxnId,
    pub collection: &'a str,
    /// `(client identity, body)` per row, in plan order.
    pub documents: &'a [(String, Vec<u8>)],
    /// One surrogate per row, parallel to `documents`.
    pub surrogates: &'a [Surrogate],
    /// `ON CONFLICT DO NOTHING`: a present key skips its row.
    pub if_absent: bool,
    /// The collection's write policy, decided on each staged row.
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
    /// The valid interval of each row, parallel to `documents`.
    pub valid_times: &'a [ValidTimeBounds],
}

/// The row count a staged point write answered with.
fn staged_affected(response: &Response) -> crate::Result<usize> {
    let value: serde_json::Value = nodedb_types::json_from_msgpack(response.payload.as_ref())
        .map_err(|e| crate::Error::Internal {
            detail: format!("staged insert count: {e}"),
        })?;
    value
        .get("affected")
        .and_then(serde_json::Value::as_u64)
        .and_then(|n| usize::try_from(n).ok())
        .ok_or_else(|| crate::Error::Internal {
            detail: format!("staged insert answered no affected count: {value}"),
        })
}

/// Inputs for [`CoreLoop::stage_apply_balance_delta`].
pub(in crate::data::executor) struct StageBalanceDeltaParams<'a> {
    pub task: &'a ExecutionTask,
    pub tid: u64,
    pub txn_id: TxnId,
    /// TARGET collection: the one the balance row lives in.
    pub collection: &'a str,
    /// The target row's client identity.
    pub document_id: &'a str,
    pub surrogate: Surrogate,
    /// The balance column being moved.
    pub column: &'a str,
    /// Signed amount to add, as an exact decimal string.
    pub delta: &'a str,
    pub join_column: &'a str,
    pub join_value: &'a str,
    /// The target collection's declared `PRIMARY KEY` column, when it has one.
    pub declared_primary_key: Option<&'a str>,
}

impl CoreLoop {
    /// Stage every row of a document batch insert. Answers the number of
    /// rows staged. A row that fails its primary-key or UNIQUE check fails
    /// the whole plan; under `if_absent` a present key skips its row.
    pub(in crate::data::executor) fn stage_document_batch_insert(
        &mut self,
        params: StageBatchInsertParams<'_>,
    ) -> Response {
        let StageBatchInsertParams {
            task,
            tid,
            txn_id,
            collection,
            documents,
            surrogates,
            if_absent,
            rls_write_check,
            valid_times,
        } = params;
        // Every overlay slot and every index is keyed by surrogate, so a row
        // without one cannot be staged.
        if surrogates.len() != documents.len() {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!(
                        "document batch insert for '{collection}' carries {} documents but {} \
                         surrogates; every row needs its surrogate to be staged",
                        documents.len(),
                        surrogates.len(),
                    ),
                },
            );
        }
        // One unbound row refuses the whole batch before any row is staged.
        for surrogate in surrogates {
            if let Some(refusal) =
                crate::data::executor::handlers::unbound_surrogate::refuse_unbound(
                    "document", collection, *surrogate,
                )
            {
                return self.response_error(task, refusal);
            }
        }
        // A page whose valid intervals do not cover every row is malformed.
        if valid_times.len() != documents.len() {
            return self.response_error(
                task,
                crate::Error::from(ValidTimeRowMissing {
                    index: valid_times.len().min(documents.len()),
                    carried: valid_times.len(),
                }),
            );
        }
        let mut affected = 0usize;
        for (((document_id, value), surrogate), valid) in
            documents.iter().zip(surrogates).zip(valid_times)
        {
            let ctx = StageCtx::new(
                task,
                tid,
                txn_id,
                collection,
                RowIdentity::from_user_key(document_id.as_str()),
                *surrogate,
            );
            // An earlier row of this page is staged by now, so a key the page
            // names twice is present for the later row.
            let staged = self.stage_point_insert(&ctx, value, if_absent, rls_write_check, *valid);
            if staged.status == Status::Error {
                return staged;
            }
            match staged_affected(&staged) {
                Ok(n) => affected += n,
                Err(e) => return self.response_error(task, e),
            }
        }
        self.stage_count_response(task, affected)
    }

    /// Stage the target row of a materialized-sum balance move with the delta
    /// added to its balance column. Answers one affected row.
    pub(in crate::data::executor) fn stage_apply_balance_delta(
        &mut self,
        params: StageBalanceDeltaParams<'_>,
    ) -> Response {
        let task = params.task;
        match self.staged_balance_row(&params) {
            Ok((identity, body, valid)) => {
                let ctx = StageCtx::new(
                    task,
                    params.tid,
                    params.txn_id,
                    params.collection,
                    identity,
                    params.surrogate,
                );
                if let Err(e) = self.stage_check_ctx_row_image(&ctx, &body) {
                    return self.response_error(task, e);
                }
                if let Err(e) = self.stage_put_valid(&ctx, body, valid) {
                    return self.response_error(task, e);
                }
                self.stage_count_response(task, 1)
            }
            Err(e) => self.response_error(task, e),
        }
    }

    /// The target row's identity, stored body and valid interval after the
    /// balance move. The move names no valid time, so the row keeps its
    /// interval.
    fn staged_balance_row(
        &self,
        params: &StageBalanceDeltaParams<'_>,
    ) -> Result<(RowIdentity, Vec<u8>, ValidTimeBounds), ErrorCode> {
        // A delta that does not parse is a malformed plan. Applying zero
        // would report a balance move that never happened.
        let delta = Decimal::from_str(params.delta).map_err(|e| ErrorCode::Internal {
            detail: format!(
                "materialized-sum delta '{}' for {}.{} is not a decimal: {e}",
                params.delta, params.collection, params.column
            ),
        })?;
        let database_id = params.task.request.database_id;
        let tenant = TenantId::new(params.tid);
        let format = self.sparse_body_format(database_id, tenant, params.collection);
        // A vector-primary row is a tagged sidecar. A document body written
        // over it would read back as tag arrays.
        if matches!(format, SparseBodyFormat::VectorSidecar) {
            return Err(crate::Error::Storage {
                engine: "materialized_sum".into(),
                detail: format!(
                    "target collection '{}' is vector-primary; its rows are metadata \
                     sidecars and cannot carry a materialized sum",
                    params.collection
                ),
            }
            .into());
        }

        let read_ctx = StageCtx::new(
            params.task,
            params.tid,
            params.txn_id,
            params.collection,
            RowIdentity::from_user_key(params.document_id),
            params.surrogate,
        );
        let Some(current) = self.stage_current_body(&read_ctx)? else {
            return Err(crate::Error::MaterializedSumTargetNotFound {
                target_collection: params.collection.to_string(),
                join_column: params.join_column.to_string(),
                join_value: params.join_value.to_string(),
            }
            .into());
        };

        let storage_key = StorageKey::for_surrogate(params.surrogate);
        let mut target_doc = sparse_body_to_native_value(&current, format.as_format_ref())?;
        let current_balance = target_doc
            .get(params.column)
            .and_then(value_to_decimal)
            .unwrap_or(Decimal::ZERO);
        let balance = crate::query::checked_decimal_add(
            current_balance,
            delta,
            &format!("{}.{}", params.collection, params.column),
        )
        .map_err(ErrorCode::from)?;
        let nodedb_types::Value::Object(object) = &mut target_doc else {
            return Err(crate::Error::Storage {
                engine: "materialized_sum".into(),
                detail: format!(
                    "target row {}/{storage_key} is not an object",
                    params.collection
                ),
            }
            .into());
        };
        // Stored as a typed Decimal so schemaless targets keep both the
        // balance and every untouched typed column exact on disk.
        object.insert(
            params.column.to_string(),
            nodedb_types::Value::Decimal(balance),
        );

        let submitted =
            doc_format::encode_typed_resolved_body(&target_doc).map_err(ErrorCode::from)?;
        let identity =
            RowIdentity::of_stored_row(&submitted, params.declared_primary_key, storage_key);
        let valid = self.stage_resolve_valid(&read_ctx, ValidTimeChange::default())?;
        let body = self.stage_encode_put_body(
            database_id.as_u64(),
            params.tid,
            params.collection,
            params.surrogate,
            &submitted,
            valid,
        )?;
        Ok((identity, body, valid))
    }
}

#[cfg(test)]
#[path = "stage_document_batch_tests.rs"]
mod tests;
