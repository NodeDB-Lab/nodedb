// SPDX-License-Identifier: BUSL-1.1

//! Columnar insert dispatcher: builds rows, applies ON CONFLICT semantics,
//! drives the per-row insert, flushes the memtable, updates spatial index.

use nodedb_types::surrogate::Surrogate;
use nodedb_types::sync::wire::{AckStatus, SyncProvenance};

use crate::bridge::envelope::{ErrorCode, Payload, Response, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::undo::UndoEntry;
use crate::data::executor::handlers::transaction::undo::memory::abort_error;
use crate::data::executor::response_codec;
use crate::data::executor::sync_gate::{SyncAdmit, ack_status_from_admit};
use crate::data::executor::task::ExecutionTask;
use nodedb_physical::physical_plan::ColumnarInsertIntent;
use nodedb_physical::physical_plan::document::{ReturningSpec, UpdateValue};

use super::row_ingest::RowIngestParams;

/// Parameters for [`CoreLoop::execute_columnar_insert`].
pub(in crate::data::executor) struct ColumnarInsertParams<'a> {
    pub collection: &'a str,
    pub payload: &'a [u8],
    pub format: &'a str,
    pub intent: ColumnarInsertIntent,
    pub on_conflict_updates: &'a [(String, UpdateValue)],
    pub surrogates: &'a [Surrogate],
    pub schema_bytes: &'a [u8],
    pub provenance: Option<&'a SyncProvenance>,
    /// System-time ordinal of the first row of a bitemporal insert, from the
    /// plan or the WAL record (`ColumnarOp::Insert::system_from`).
    pub system_from: Option<i64>,
    /// The stamps of each row of a RESTORE re-issue, from the plan or the
    /// WAL record (`ColumnarOp::Insert::restored_versions`). Empty for every
    /// other insert.
    pub restored_versions: &'a [nodedb_types::columnar::RestoredVersion],
    /// Compiled row-level-security WRITE predicate carried by the plan.
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
    /// Projection for a `RETURNING` clause, when the statement carried one.
    pub returning: Option<&'a ReturningSpec>,
    /// Compiled row-level-security READ predicate gating the rows `returning`
    /// emits. A separate gate from `rls_write_check`: that one decides whether
    /// the write happens, this one decides what may be shown back.
    pub rls_filters: &'a [u8],
    /// Inside a transaction batch: the undo log the R-tree maintenance this
    /// insert performs is recorded on, so a rollback un-indexes the rows it
    /// removes. `None` on the autocommit path.
    pub spatial_undo: Option<&'a mut Vec<UndoEntry>>,
}

impl CoreLoop {
    /// Execute a columnar insert: write rows from MessagePack payload to
    /// `MutationEngine`, applying intent-specific semantics on duplicate
    /// PK (upsert-overwrite for `Insert` and `Put`, silent skip for
    /// `InsertIfAbsent`, merge-via-`apply_on_conflict_updates` for `Put`
    /// with non-empty `on_conflict_updates`).
    ///
    /// When `provenance` is `Some`, the sync idempotency gate runs first.
    /// Duplicate / Fenced / Gap arms return `SyncAckResult` via
    /// `response_with_payload` without touching engine state.
    /// Apply → proceed with insert → call `sync_commit` → return
    /// `SyncAckResult{Applied}`.
    ///
    /// When `provenance` is `None` (SQL path), behave as before.
    pub(in crate::data::executor) fn execute_columnar_insert(
        &mut self,
        task: &ExecutionTask,
        params: ColumnarInsertParams<'_>,
    ) -> Response {
        let ColumnarInsertParams {
            collection,
            payload,
            format: _format,
            intent,
            on_conflict_updates,
            surrogates,
            schema_bytes,
            provenance,
            system_from,
            restored_versions,
            rls_write_check,
            returning,
            rls_filters,
            spatial_undo,
        } = params;
        let sync_prov = provenance.filter(|p| p.producer_id != 0);
        // ── Sync idempotency gate (Data-Plane side) ──────────────────────────
        if let Some(prov) = provenance {
            let admit = self.sync_admit(prov);
            match admit {
                SyncAdmit::Apply => {
                    // Fall through to the insert path below.
                }
                non_apply => {
                    let current_hwm = self.sync_hwm_value(prov.producer_id, prov.stream_id);
                    return self.sync_ack_response(
                        task,
                        ack_status_from_admit(&non_apply),
                        current_hwm,
                    );
                }
            }
        }
        // Parse payload: msgpack-encoded nodedb_types::Value (array or object).
        let ndb_rows = match decode_columnar_rows(payload) {
            Ok(rows) => rows,
            Err(detail) => return self.sync_malformed_or_internal(task, detail, sync_prov),
        };

        let engine_key = (
            task.request.database_id,
            task.request.tenant_id,
            collection.to_string(),
        );
        let tid = task.request.tenant_id.as_u64();
        let bitemporal = self.is_bitemporal(task.request.database_id.as_u64(), tid, collection);
        // Ensure MutationEngine exists (auto-create on first write). Prefers
        // the DDL schema carried on `schema_bytes` over inference from the
        // payload — inference cannot distinguish JSON columns from plain
        // strings because both arrive as `Value::String`. Shared with the
        // in-transaction staging path so a staged insert into a brand-new
        // collection registers the same schema (see
        // `ensure_columnar_engine_schema` doc comment).
        let schema = match self.ensure_columnar_engine_schema(
            &engine_key,
            collection,
            bitemporal,
            &ndb_rows[0],
            schema_bytes,
        ) {
            Ok(schema) => schema,
            Err(e) => {
                return self.sync_or_error_response(
                    task,
                    ErrorCode::from(e),
                    collection,
                    sync_prov,
                );
            }
        };

        let emit_events = self.columnar_emits_events(task, collection);
        let mut outcome = match self.insert_columnar_rows(
            task,
            RowIngestParams {
                engine_key: &engine_key,
                schema: &schema,
                bitemporal,
                system_from,
                intent,
                on_conflict_updates,
                surrogates,
                ndb_rows: &ndb_rows,
                restored_versions,
                rls_write_check,
                provenance,
                collect_stored_rows: returning.is_some(),
                collect_events: emit_events,
            },
        ) {
            Ok(outcome) => outcome,
            Err(response) => {
                return self.sync_refuse_or_response(task, response, collection, sync_prov);
            }
        };
        let accepted = outcome.accepted;
        let geometry_deltas =
            self.publish_columnar_geometry(task, collection, outcome.geometry_rows);
        let has_caller_undo = spatial_undo.is_some();
        let mut local_undo = Vec::new();
        let undo_log = match spatial_undo {
            Some(undo_log) => undo_log,
            None => {
                if let Some(entry) = outcome.insert_undo.take() {
                    local_undo.push(entry);
                }
                &mut local_undo
            }
        };
        for delta in geometry_deltas {
            Self::push_geometry_index_undo(undo_log, delta);
        }
        if !outcome.search_rows.is_empty()
            && let Err(e) = self.publish_columnar_search_rows(
                super::ColumnarSearchTarget {
                    database_id: task.request.database_id.as_u64(),
                    tid,
                    collection,
                    schema: &schema,
                },
                &outcome.search_rows,
                Some(undo_log),
            )
        {
            if has_caller_undo {
                return self.response_error(task, e);
            }
            let reversal =
                self.undo_memory_effects(task.request.database_id.as_u64(), tid, local_undo);
            return self.sync_or_error_response(
                task,
                ErrorCode::from(abort_error(e, reversal)),
                collection,
                sync_prov,
            );
        }

        if let Err(e) = self.finish_columnar_insert_bookkeeping(task, collection, accepted) {
            return self.response_error(task, e);
        }

        // The rows are applied, so their events and the sync mark are owed even
        // when the flush below fails. Without the mark the producer sends an
        // applied frame again.
        if accepted > 0 && emit_events {
            for ev in &outcome.event_rows {
                let op = if ev.prior.is_some() {
                    crate::event::WriteOp::Update
                } else {
                    crate::event::WriteOp::Insert
                };
                let row_id = super::columnar_row_id(&schema, &ev.new_row, ev.surrogate);
                self.emit_columnar_row_event(
                    task,
                    collection,
                    &schema,
                    op,
                    row_id,
                    Some(&ev.new_row),
                    ev.prior.as_deref(),
                );
            }
        }

        if let Some(prov) = provenance {
            self.sync_commit(prov);
        }

        if let Err(response) = self.flush_columnar_memtable_if_needed(task, &engine_key, collection)
        {
            return response;
        }

        tracing::debug!(
            core = self.core_id,
            %collection,
            accepted,
            total = ndb_rows.len(),
            "columnar insert complete"
        );

        // The sync path returns the SyncAckResult payload.
        if let Some(prov) = provenance {
            let applied_seq = self.sync_hwm_value(prov.producer_id, prov.stream_id);
            return self.sync_ack_response(task, AckStatus::Applied, applied_seq);
        }

        // Answered after the flush and the geometry indexing above, so the rows
        // reported are rows a concurrent `SELECT` can already find — a response
        // sent before them would be true of the memtable and not yet of the
        // collection.
        if let Some(spec) = returning {
            return self.columnar_stored_returning_response(
                task,
                spec,
                rls_filters,
                &schema,
                &outcome.stored_rows,
            );
        }

        let result = serde_json::json!({
            "accepted": accepted,
            "collection": collection,
        });
        let json = match response_codec::encode_json_as_msgpack(&result) {
            Ok(b) => b,
            Err(e) => {
                return self.response_error(task, ErrorCode::from(e));
            }
        };
        Response {
            request_id: task.request.request_id,
            status: Status::Ok,
            attempt: 1,
            partial: false,
            payload: Payload::from_vec(json),
            watermark_lsn: self.watermark,
            error_code: None,
            stage_vote: None,
            read_vshards: crate::types::ReadShards::new(),
            write_set: Vec::new(),
            read_surrogates: None,
        }
    }

    fn finish_columnar_insert_bookkeeping(
        &mut self,
        task: &ExecutionTask,
        collection: &str,
        accepted: u64,
    ) -> crate::Result<()> {
        if accepted > 0 {
            self.invalidate_aggregate_cache_for_collection(
                task.request.database_id.as_u64(),
                task.request.tenant_id.as_u64(),
                collection,
            );
        }
        self.checkpoint_coordinator
            .mark_dirty("columnar", accepted as usize);
        if accepted > 0 {
            self.note_collection_write(task, collection)?;
        }
        Ok(())
    }
}

fn decode_columnar_rows(payload: &[u8]) -> Result<Vec<nodedb_types::Value>, String> {
    let rows = match nodedb_types::value_from_msgpack(payload) {
        Ok(nodedb_types::Value::Array(arr)) => arr,
        Ok(v @ nodedb_types::Value::Object(_)) => vec![v],
        Ok(_) => return Err("columnar insert: payload must be array or object".into()),
        Err(e) => return Err(format!("columnar insert: invalid payload: {e}")),
    };
    if rows.is_empty() {
        return Err("empty payload".into());
    }
    Ok(rows)
}

#[cfg(test)]
#[path = "sync_policy_tests.rs"]
mod sync_policy_tests;

#[cfg(test)]
#[path = "sync_input_tests.rs"]
mod sync_input_tests;
