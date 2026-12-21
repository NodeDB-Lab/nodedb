// SPDX-License-Identifier: BUSL-1.1

//! Statement-time staging for predicate `DELETE ... WHERE <predicate>`
//! (`DocumentOp::BulkDelete`) inside a transaction. A `RETURNING` clause does
//! not change what is staged — the matched rows are tombstoned identically;
//! the reply projects their pre-deletion images per the clause.
//!
//! Mirrors point `DELETE` staging in `dispatch.rs` (`stage_point_delete`):
//! each row in the BASE ∪ OVERLAY matching set (resolved via
//! [`CoreLoop::txn_matching_rows`]) is recorded as a staged tombstone.
//! Nothing is written durably here — cascades (inverted index, secondary
//! indexes, graph edges) run only at COMMIT replay through the real apply
//! path, exactly as a staged point delete defers its cascade today.

use nodedb_types::StorageKey;

use super::body::stored_row_identity;
use super::stage_returning::{StageReturning, StagedRowsOf};
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::bulk_dml::{TxnPrediction, decode_bulk_filters};
use crate::data::executor::response_codec;
use crate::data::executor::task::ExecutionTask;
use crate::types::{DatabaseId, TenantId, TxnId};

/// Routing identity + payload for one staged `BulkDelete`, bundled to keep
/// the entry point within the argument-count budget.
pub(in crate::data::executor) struct StageBulkDeleteParams<'a> {
    pub task: &'a ExecutionTask,
    pub tid: u64,
    pub txn_id: TxnId,
    pub collection: &'a str,
    pub filter_bytes: &'a [u8],
    /// Compiled RLS write policy gating each matched row's removal, decided
    /// against its pre-deletion image.
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
    /// Declared `PRIMARY KEY` column of the collection, `None` otherwise.
    /// Names the column each removed row's identity is read from.
    pub declared_primary_key: Option<&'a str>,
    /// The plan's `RETURNING` spec, `None` when it carries none.
    pub returning: Option<StageReturning<'a>>,
    /// The rows the Control Plane read at this statement. `None` when the
    /// plan carries none.
    pub prediction: Option<TxnPrediction<'a>>,
    /// The cut BASE is matched at: `None` for each row's current version,
    /// `Some` for the block's snapshot ordinal.
    pub system_as_of: Option<i64>,
}

impl CoreLoop {
    /// Stage a predicate `DELETE` at statement time: resolve the current
    /// BASE ∪ OVERLAY matching set and tombstone each match. Returns
    /// `{"affected": N}` in the same shape `execute_bulk_delete` returns for
    /// the autocommit path.
    pub(in crate::data::executor) fn stage_bulk_delete(
        &mut self,
        params: StageBulkDeleteParams<'_>,
        limit: Option<usize>,
    ) -> Response {
        let StageBulkDeleteParams {
            task,
            tid,
            txn_id,
            collection,
            filter_bytes,
            rls_write_check,
            declared_primary_key,
            returning,
            prediction,
            system_as_of,
        } = params;
        let database_id = task.request.database_id;
        let coll_key: (DatabaseId, TenantId, String) =
            (database_id, TenantId::new(tid), collection.to_string());

        // The BASE ∪ OVERLAY matching set, BASE read at the match's cut: the
        // block's snapshot, or each row's current version.
        let rows = match decode_bulk_filters(filter_bytes).and_then(|filters| {
            let mut matched = self.txn_matching_rows(txn_id, &coll_key, &filters, system_as_of)?;
            if let Some(max) = limit {
                matched.truncate(max);
            }
            Ok(matched)
        }) {
            Ok(rows) => rows,
            Err(e) => return self.response_error(task, e),
        };

        // The carried prediction is the read the Control Plane took at this
        // statement. Rows that differ refuse the stage before anything stages,
        // and the Control Plane reads again.
        if let Some(prediction) = prediction
            && !prediction.holds(&rows)
        {
            return self.response_error(task, ErrorCode::OllpRetryRequired);
        }

        // Gate every matched row on the collection's write policy BEFORE any
        // tombstone is staged, so a rejected row cannot leave the rows ahead of
        // it already hidden from the rest of the transaction. Each row's
        // current BASE ∪ OVERLAY body is the pre-deletion image the policy
        // decides — the only image a delete has.
        // Each row's identity is read from the pre-image the delete removes,
        // by the same rule INSERT minted it with.
        let strict_schema = self.resolve_strict_schema(database_id.as_u64(), tid, collection);
        let identified: Vec<(StorageKey, nodedb_types::RowIdentity, &Vec<u8>)> = rows
            .iter()
            .map(|(row_key, body)| {
                let identity = stored_row_identity(
                    body,
                    strict_schema.as_ref(),
                    declared_primary_key,
                    *row_key,
                );
                (*row_key, identity, body)
            })
            .collect();

        if !matches!(
            rls_write_check.decision(),
            nodedb_types::WriteGateDecision::AdmitAll
        ) {
            for (_, identity, body) in &identified {
                if let Err(e) = self.stage_admit_write(
                    rls_write_check,
                    body,
                    identity,
                    database_id.as_u64(),
                    tid,
                    collection,
                ) {
                    return self.response_error(task, e);
                }
            }
        }

        let mut affected = 0u64;
        for (row_key, identity, _body) in &identified {
            let surrogate = row_key.surrogate().as_u32();
            if let Err(e) =
                self.txn_overlay_mut(txn_id)
                    .insert_tombstone(coll_key.clone(), surrogate, identity)
            {
                return self.response_error(task, e);
            }
            affected += 1;
        }

        if let Some(returning) = returning {
            let removed: Vec<(&nodedb_types::RowIdentity, &[u8])> = identified
                .iter()
                .map(|(_, identity, body)| (identity, body.as_slice()))
                .collect();
            return self.staged_returning_response(
                StagedRowsOf {
                    task,
                    database_id: database_id.as_u64(),
                    tid,
                    collection,
                },
                returning,
                affected,
                &removed,
            );
        }

        match response_codec::encode_json_as_msgpack(&serde_json::json!({ "affected": affected })) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(task, ErrorCode::from(e)),
        }
    }
}

#[cfg(test)]
#[path = "stage_bulk_delete_tests.rs"]
mod tests;
