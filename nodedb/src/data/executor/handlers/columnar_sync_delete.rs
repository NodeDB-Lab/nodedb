// SPDX-License-Identifier: BUSL-1.1

//! Sync-gated columnar delete and truncate: a `ColumnarOp::ResolvedDelete`
//! or `ColumnarOp::Truncate` that carries a Lite frame's provenance.
//!
//! The frame passes the idempotency gate first. A frame the gate does not
//! admit answers with its gate status and changes nothing. An admitted frame
//! applies through the same handler a SQL delete or truncate uses, then
//! advances the stream's high-water mark.
//!
//! A sync delete is idempotent. A key with no current row is skipped, never
//! refused: the producer deleted a row Origin no longer holds. The drift
//! check of the SQL path does not apply, because a sync frame was not
//! resolved against Origin's rows. A frame with no keys left still advances
//! the mark.
//!
//! WAL replay runs the same functions with the record's provenance, so a
//! replayed frame restores the mark exactly as the live apply set it.

use nodedb_types::Value;
use nodedb_types::sync::violation::ViolationType;
use nodedb_types::sync::wire::{AckStatus, SyncProvenance};
use tracing::debug;

use crate::bridge::envelope::{ErrorCode, Response, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_truncate::TruncateHistory;
use crate::data::executor::sync_gate::{SyncAdmit, ack_status_from_admit};
use crate::data::executor::task::ExecutionTask;

/// A shipped key whose shape does not fit the collection's key columns.
#[derive(Debug, thiserror::Error)]
#[error("columnar sync delete on '{collection}': key {key:?} does not fit: {source}")]
struct KeyShapeError {
    collection: String,
    key: Box<Value>,
    source: Box<nodedb_columnar::ColumnarError>,
}

impl CoreLoop {
    /// Apply a sync delete of the rows `pks` names.
    ///
    /// Each key is the key column's value, or for a composite key a
    /// `Value::Array` of every key column in schema order. A key of the
    /// wrong shape refuses the frame terminally and consumes its sequence.
    pub(in crate::data::executor) fn execute_columnar_sync_delete(
        &mut self,
        task: &ExecutionTask,
        collection: &str,
        pks: &[Value],
        system_from: Option<i64>,
        provenance: &SyncProvenance,
    ) -> Response {
        if let Some(response) = self.sync_gate_refusal(task, provenance) {
            return response;
        }
        let rls_write_check = match &task.request.plan {
            crate::bridge::envelope::PhysicalPlan::Columnar(
                nodedb_physical::physical_plan::ColumnarOp::ResolvedDelete {
                    rls_write_check, ..
                },
            ) => rls_write_check,
            other => {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!(
                            "columnar sync delete expected ResolvedDelete plan for '{collection}', got {other:?}"
                        ),
                    },
                );
            }
        };
        if matches!(
            rls_write_check.decision(),
            nodedb_types::WriteGateDecision::DenyNotInjected
        ) {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!(
                        "write plan for '{collection}' reached columnar sync delete before RLS \
                         injection ran; this is an internal invariant break, not a policy rejection"
                    ),
                },
            );
        }

        let present = match self.present_columnar_keys(task, collection, pks) {
            Ok(present) => present,
            Err(e) => {
                return self.sync_reject_response(
                    task,
                    ViolationType::SchemaViolation {
                        field: "primary key".into(),
                        reason: e.to_string(),
                    },
                    provenance,
                );
            }
        };
        debug!(
            core = self.core_id,
            %collection,
            shipped = pks.len(),
            present = present.len(),
            "columnar sync delete"
        );

        if !present.is_empty() {
            if let Err(e) =
                self.admit_columnar_sync_delete_rows(task, collection, &present, rls_write_check)
            {
                return self.sync_or_error_response(
                    task,
                    ErrorCode::from(e),
                    collection,
                    Some(provenance),
                );
            }
            let response = self.execute_columnar_resolved_delete(
                task,
                crate::data::executor::handlers::columnar_resolved_mutation::ColumnarResolvedDelete {
                    collection,
                    pks: &present,
                    system_from,
                    returning: None,
                    rls_filters: &[],
                },
                None,
            );
            if response.status != Status::Ok {
                return response;
            }
        }
        self.sync_applied_response(task, provenance)
    }

    fn admit_columnar_sync_delete_rows(
        &self,
        task: &ExecutionTask,
        collection: &str,
        present: &[Value],
        rls_write_check: &nodedb_types::RlsWriteCheck,
    ) -> crate::Result<()> {
        if !matches!(
            rls_write_check.decision(),
            nodedb_types::WriteGateDecision::Evaluate(_)
        ) {
            return Ok(());
        }
        let key = (
            task.request.database_id,
            task.request.tenant_id,
            collection.to_string(),
        );
        let engine = self
            .columnar_engines
            .get(&key)
            .ok_or_else(|| crate::Error::Internal {
                detail: format!("columnar engine missing for collection '{collection}'"),
            })?;
        let schema = engine.schema().clone();
        let crs = self.crs_context();
        let tid = task.request.tenant_id.as_u64();
        for pk in present {
            let pk_bytes = engine
                .encode_key(pk)
                .map_err(|source| crate::Error::Internal {
                    detail: format!(
                        "columnar sync delete pre-image key encode on '{collection}': {source}"
                    ),
                })?;
            let row = self
                .read_columnar_row_by_pk(&key, &pk_bytes)?
                .ok_or_else(|| crate::Error::RejectedAuthz {
                    tenant_id: crate::types::TenantId::new(tid),
                    resource: format!(
                        "RLS write policy on '{collection}': target row pre-image missing, failing closed"
                    ),
                })?;
            crate::data::executor::handlers::rls_write_gate::admit_columnar_row(
                rls_write_check,
                &row,
                &schema,
                tid,
                collection,
                &crs,
            )?;
        }
        Ok(())
    }

    /// Apply a sync truncate of the collection.
    pub(in crate::data::executor) fn execute_columnar_sync_truncate(
        &mut self,
        task: &ExecutionTask,
        collection: &str,
        history: TruncateHistory,
        provenance: &SyncProvenance,
    ) -> Response {
        if let Some(response) = self.sync_gate_refusal(task, provenance) {
            return response;
        }
        let response = self.execute_columnar_truncate(task, collection, history, None);
        if response.status != Status::Ok {
            return response;
        }
        self.sync_applied_response(task, provenance)
    }

    /// The gate's answer for a frame it does not admit. `None` admits the
    /// frame.
    fn sync_gate_refusal(
        &mut self,
        task: &ExecutionTask,
        provenance: &SyncProvenance,
    ) -> Option<Response> {
        match self.sync_admit(provenance) {
            SyncAdmit::Apply => None,
            admit @ (SyncAdmit::Duplicate | SyncAdmit::Fenced | SyncAdmit::Gap { .. }) => {
                let applied_seq = self.sync_hwm_value(provenance.producer_id, provenance.stream_id);
                Some(self.sync_ack_response(task, ack_status_from_admit(&admit), applied_seq))
            }
        }
    }

    /// Advance the mark past an applied frame and answer `Applied`.
    fn sync_applied_response(
        &mut self,
        task: &ExecutionTask,
        provenance: &SyncProvenance,
    ) -> Response {
        self.sync_commit(provenance);
        let applied_seq = self.sync_hwm_value(provenance.producer_id, provenance.stream_id);
        self.sync_ack_response(task, AckStatus::Applied, applied_seq)
    }

    /// The keys of `pks` that name a current row, in order.
    ///
    /// A collection with no engine on this core holds no row. `Err` names a
    /// key whose shape does not fit the collection's key columns.
    fn present_columnar_keys(
        &self,
        task: &ExecutionTask,
        collection: &str,
        pks: &[Value],
    ) -> Result<Vec<Value>, KeyShapeError> {
        let key = (
            task.request.database_id,
            task.request.tenant_id,
            collection.to_string(),
        );
        let Some(engine) = self.columnar_engines.get(&key) else {
            return Ok(Vec::new());
        };
        let mut seen = std::collections::HashSet::with_capacity(pks.len());
        let mut present = Vec::with_capacity(pks.len());
        for pk in pks {
            let bytes = engine.encode_key(pk).map_err(|source| KeyShapeError {
                collection: collection.to_string(),
                key: Box::new(pk.clone()),
                source: Box::new(source),
            })?;
            if engine.pk_index().get(&bytes).is_some() && seen.insert(bytes) {
                present.push(pk.clone());
            }
        }
        Ok(present)
    }
}

#[cfg(test)]
#[path = "columnar_sync_delete_tests.rs"]
mod tests;
