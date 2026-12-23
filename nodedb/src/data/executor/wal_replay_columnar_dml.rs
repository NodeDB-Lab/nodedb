// SPDX-License-Identifier: BUSL-1.1

//! WAL replay for columnar predicate DML (`ColumnarOp::Update` /
//! `ColumnarOp::Delete`, autocommit path).
//!
//! `wal_append_if_write` appends a [`nodedb_types::columnar::ColumnarDmlWalRecord`]
//! BEFORE dispatch (see `control::server::wal_dispatch::core`), carrying the
//! predicate — collection, filters, and (for `Update`) field assignments —
//! rather than a row post-image, because the matching set is only known once
//! the Data Plane scans current state. Replay re-executes the exact predicate
//! through the exact same live handler (`execute_columnar_update` /
//! `execute_columnar_delete`) that ran on first application, so replay and
//! live semantics cannot diverge.
//!
//! ## Idempotence constraint, and the floor that satisfies it
//!
//! `Delete` (tombstone bit + PK-index removal) is idempotent. `Update` is
//! **not**: it is implemented as delete-old-PK + insert-new-row, so a second
//! application appends a duplicate row. Correctness rests entirely on this
//! function being invoked exactly once per record, in ascending LSN order,
//! against engine state that does not already contain it.
//!
//! Without `columnar_checkpoint`, that guarantee would hold trivially: state is
//! rebuilt from scratch on every restart. `ColumnarOp::Update` / `ColumnarOp::Delete`
//! target only the plain-columnar and spatial profiles
//! (`sql_plan_convert/dml/update_delete` routes
//! `EngineType::Columnar | EngineType::Spatial` here and nothing else), and
//! those profiles live in `CoreLoop::columnar_engines` /
//! `columnar_flushed_segments` — an in-memory `MutationEngine` plus in-memory
//! flushed segment bytes with no store behind them. Replay from empty state has
//! no durable partial state to double-apply against.
//!
//! `columnar_checkpoint` changes that. Restoring a generation means replay
//! starts from state that already contains every record at or below the
//! manifest's LSN, which is exactly the precondition this function's
//! non-idempotence depends on. [`ReplayFloors::columnar`] carries that LSN and
//! gates those records out; everything above it is absent from the restored
//! state and must still replay. Without the gate the checkpoint would duplicate
//! rows; without the replay above it the checkpoint would lose them.
//!
//! Note the gate is NOT the timeseries collection stamp
//! (`timeseries_checkpoint::stamp`): that stamp covers the separate
//! `ts_registries` / bucketed-partition machinery, which this op pair never
//! targets.

use super::core_loop::CoreLoop;
use super::handlers::columnar_mutation::ColumnarDml;
use super::handlers::columnar_update_prepare::MovedRowSurrogates;
use crate::bridge::envelope::{PhysicalPlan, Status};
use crate::types::{DatabaseId, Lsn, TenantId};
use nodedb_physical::physical_plan::ColumnarOp;
use nodedb_types::columnar::ColumnarDmlWalRecord;
use nodedb_types::{RlsWriteCheck, Surrogate, Value};

impl CoreLoop {
    /// Try to decode `payload` as a `columnar_dml` predicate-DML record and,
    /// if it is one, replay it. Returns `None` when the payload does not
    /// decode as this shape (caller then decodes the row-payload and
    /// timeseries-tuple shapes `decode_batch_record` reads), `Some(0)` when it decoded but was
    /// tombstoned, already covered by the restored columnar checkpoint, or the
    /// live re-execution reported a typed error (logged, never panics),
    /// `Some(1)` on successful replay.
    pub(in crate::data::executor) fn try_replay_columnar_predicate_dml(
        &mut self,
        payload: &[u8],
        tenant_id: u64,
        database_id: DatabaseId,
        record_lsn: u64,
        tombstones: &nodedb_wal::TombstoneSet,
        truncate_floors: &super::wal_replay_columnar_truncate::TruncateFloors,
    ) -> Option<usize> {
        let record: ColumnarDmlWalRecord = zerompk::from_msgpack(payload).ok()?;
        if record.kind != "columnar_dml" {
            return None;
        }

        if tombstones.is_tombstoned(
            database_id.as_u64(),
            tenant_id,
            &record.collection,
            record_lsn,
        ) {
            return Some(0);
        }
        // A later truncate removed every row this predicate could touch.
        if truncate_floors.covers_collection(
            database_id,
            TenantId::new(tenant_id),
            &record.collection,
            record_lsn,
        ) {
            return Some(0);
        }

        // Already folded into the restored checkpoint. Re-executing an `Update`
        // here would append a duplicate row (delete-old-PK + insert-new-row is
        // not idempotent), so the gate precedes the re-execution rather than
        // trying to detect the duplicate afterwards. Returns `Some(0)` and not
        // `None`: the record decoded as this shape, so the caller must not fall
        // through to its row-payload decoders and mis-classify it.
        if self.replay_watermark_skips(self.floors.replay_floors.columnar.covers(record_lsn)) {
            return Some(0);
        }

        let tid = TenantId::new(tenant_id);
        // The record decoded as this shape, so a skip is `Some(0)`, never a
        // fall-through to the row-payload decoders.
        let Some(vshard_id) =
            self.replay_vshard("columnar", record_lsn, database_id, &record.collection)
        else {
            return Some(0);
        };
        let Some(qualified) = self.replay_qualified(
            "columnar",
            record_lsn,
            database_id,
            record.collection.clone(),
        ) else {
            return Some(0);
        };
        // An assignment that does not decode rejects the record, the same way
        // a malformed resolved row does below.
        let updates = match crate::wal::decode_columnar_dml_updates(&record.updates) {
            Ok(updates) => updates,
            Err(e) => {
                self.replay_record_rejected(
                    "columnar",
                    record_lsn,
                    Some(Box::new(crate::bridge::envelope::ErrorCode::from(e))),
                    &format!(
                        "columnar predicate DML on '{}': malformed assignment",
                        record.collection
                    ),
                );
                return Some(0);
            }
        };

        // The task carries the real predicate even though today's handlers read
        // only `task.request.{database_id, tenant_id}`. A placeholder plan would
        // silently degrade to a no-op against an empty collection name the day a
        // handler starts reading the plan; on a once-per-record startup path the
        // clone costs nothing worth that risk.
        // No predicate here: this is crash-recovery replay of an
        // already-committed WAL record. The identity that wrote it is not
        // present at boot to resolve `$auth.*` against. A refused write never
        // reaches replay at all — its record is cancelled by a
        // `WriteAborted` marker before the refusal is acknowledged.
        let plan = if record.is_update {
            PhysicalPlan::Columnar(ColumnarOp::Update {
                collection: qualified,
                filters: record.filters.clone(),
                updates: updates.clone(),
                system_from: record.system_from,
                rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
                system_time: nodedb_types::SystemTimeScope::Current,
                returning: None,
                rls_filters: Vec::new(),
                assigns_key: false,
            })
        } else {
            PhysicalPlan::Columnar(ColumnarOp::Delete {
                collection: qualified,
                filters: record.filters.clone(),
                system_from: record.system_from,
                rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
                system_time: nodedb_types::SystemTimeScope::Current,
                returning: None,
                rls_filters: Vec::new(),
                limit: None,
            })
        };
        let task = Self::replay_task(
            tid,
            database_id,
            vshard_id,
            plan,
            Some(Lsn::new(record_lsn)),
        );

        // Re-execute via the same live handlers the autocommit dispatch used.
        // Inside a committed-redo install the handlers capture the pre-image
        // of every row they change, so a later sub-record's failure rolls the
        // mutation back with the rest of the record.
        //
        // Replay carries no predicate. The policy decided these rows when the
        // record was written, and the identity that wrote it is not present at
        // boot to resolve `$auth.*` against. A refused write never reaches
        // replay: its record is cancelled by a `WriteAborted` marker before
        // the refusal is acknowledged.
        let replay_check = nodedb_types::RlsWriteCheck::already_decided_elsewhere();
        let mut undo = Vec::new();
        let recording = self.recording_redo_undo();
        let response = if record.is_update {
            self.execute_columnar_update(
                &task,
                ColumnarDml {
                    collection: &record.collection,
                    filter_bytes: &record.filters,
                    // The stamp the live update took, so replay writes the
                    // same version keys.
                    system_from: record.system_from,
                    rls_write_check: &replay_check,
                    returning: None,
                    rls_filters: &[],
                },
                &updates,
                // A predicate record names no surrogate for a moved row.
                MovedRowSurrogates::KeepOld,
                recording.then_some(&mut undo),
            )
        } else {
            self.execute_columnar_delete(
                &task,
                ColumnarDml {
                    collection: &record.collection,
                    filter_bytes: &record.filters,
                    // The stamp the live delete's tombstones took.
                    system_from: record.system_from,
                    rls_write_check: &replay_check,
                    returning: None,
                    rls_filters: &[],
                },
                recording.then_some(&mut undo),
                None,
            )
        };
        self.record_redo_undo(undo);

        if response.status != Status::Ok {
            self.replay_record_rejected(
                "columnar",
                record_lsn,
                response.error_code,
                &format!(
                    "columnar predicate DML replay on '{}' failed (update: {})",
                    record.collection, record.is_update
                ),
            );
            return Some(0);
        }
        Some(1)
    }

    /// Try to decode `payload` as a `columnar_resolved_dml` record (the
    /// resolved-row-set form of `ColumnarOp::ResolvedUpdate` /
    /// `ColumnarOp::ResolvedDelete`) and, if it is one, replay it.
    ///
    /// Returns `None` when the payload does not decode as this shape,
    /// `Some(0)` when it decoded but was tombstoned, already covered by the
    /// restored columnar checkpoint, failed to decode a row, or the live
    /// re-execution reported a typed error, `Some(1)` on successful replay.
    ///
    /// Replay carries `RlsWriteCheck::already_decided_elsewhere()`: the
    /// policy decided these rows when the record was written, and the
    /// identity that wrote it is not present at boot to resolve `$auth.*`
    /// against. A refused write never reaches replay — its record is
    /// cancelled by a `WriteAborted` marker before the refusal is
    /// acknowledged.
    ///
    /// ## The drift check at replay
    ///
    /// `execute_columnar_resolved_update` / `execute_columnar_resolved_delete`
    /// verify every shipped PK is still present before mutating anything, and
    /// answer `ErrorCode::OllpRetryRequired` on a miss. On the live write path
    /// that code asks the caller to re-resolve and retry. Replay has no
    /// caller to retry against — it runs once, against state rebuilt from the
    /// committed WAL prefix, which by construction already contains every row
    /// this record's rows were resolved against. So a miss here is never a
    /// normal drift condition; it is a genuine WAL/state inconsistency. This
    /// function does not treat that specially — it can't distinguish
    /// `OllpRetryRequired` from any other execution error at the response
    /// level — but it reports it exactly like the existing predicate-DML
    /// replay reports any failed re-execution: `warn!` with the LSN, then
    /// skip the record rather than aborting boot. Matching that established
    /// idiom (rather than inventing a second failure-reporting path in the
    /// same file) keeps one place operators check for a botched columnar WAL
    /// replay.
    pub(in crate::data::executor) fn try_replay_columnar_resolved_predicate_dml(
        &mut self,
        payload: &[u8],
        tenant_id: u64,
        database_id: DatabaseId,
        record_lsn: u64,
        tombstones: &nodedb_wal::TombstoneSet,
        truncate_floors: &super::wal_replay_columnar_truncate::TruncateFloors,
    ) -> Option<usize> {
        let record: nodedb_types::columnar::ColumnarResolvedDmlWalRecord =
            zerompk::from_msgpack(payload).ok()?;
        if record.kind != "columnar_resolved_dml" {
            return None;
        }

        if tombstones.is_tombstoned(
            database_id.as_u64(),
            tenant_id,
            &record.collection,
            record_lsn,
        ) {
            return Some(0);
        }
        // A later truncate removed every row this record names.
        if truncate_floors.covers_collection(
            database_id,
            TenantId::new(tenant_id),
            &record.collection,
            record_lsn,
        ) {
            return Some(0);
        }

        if self.replay_watermark_skips(self.floors.replay_floors.columnar.covers(record_lsn)) {
            return Some(0);
        }

        let tid = TenantId::new(tenant_id);
        // The record decoded as this shape, so a skip is `Some(0)`, never a
        // fall-through to the row-payload decoders.
        let Some(vshard_id) =
            self.replay_vshard("columnar", record_lsn, database_id, &record.collection)
        else {
            return Some(0);
        };
        let Some(qualified) = self.replay_qualified(
            "columnar",
            record_lsn,
            database_id,
            record.collection.clone(),
        ) else {
            return Some(0);
        };
        let replay_check = RlsWriteCheck::already_decided_elsewhere();

        let response = if record.is_update {
            let mut rows: Vec<(Value, Vec<Value>)> = Vec::with_capacity(record.rows.len());
            for wal_row in &record.rows {
                let pk = match nodedb_types::value_from_msgpack(&wal_row.pk_msgpack) {
                    Ok(v) => v,
                    Err(e) => {
                        self.replay_record_rejected(
                            "columnar",
                            record_lsn,
                            None,
                            &format!(
                                "columnar resolved-row-set DML on '{}': malformed PK: {e}",
                                record.collection
                            ),
                        );
                        return Some(0);
                    }
                };
                let new_row = match nodedb_types::value_from_msgpack(&wal_row.new_row_msgpack) {
                    Ok(Value::Array(arr)) => arr,
                    Ok(_) | Err(_) => {
                        self.replay_record_rejected(
                            "columnar",
                            record_lsn,
                            None,
                            &format!(
                                "columnar resolved-row-set DML on '{}': malformed post-image row",
                                record.collection
                            ),
                        );
                        return Some(0);
                    }
                };
                rows.push((pk, new_row));
            }
            let new_surrogates: Vec<Option<Surrogate>> = record
                .rows
                .iter()
                .map(|row| row.new_surrogate.map(Surrogate::new))
                .collect();
            let moved = if new_surrogates.iter().any(Option::is_some) {
                MovedRowSurrogates::Bound(&new_surrogates)
            } else {
                MovedRowSurrogates::KeepOld
            };
            let plan = PhysicalPlan::Columnar(ColumnarOp::ResolvedUpdate {
                collection: qualified,
                rows: rows.clone(),
                expected_versions: Vec::new(),
                system_from: record.system_from,
                rls_write_check: replay_check.clone(),
                returning: None,
                rls_filters: Vec::new(),
                new_surrogates: new_surrogates.clone(),
            });
            let task = Self::replay_task(
                tid,
                database_id,
                vshard_id,
                plan,
                Some(Lsn::new(record_lsn)),
            );
            self.execute_columnar_resolved_update(
                &task,
                crate::data::executor::handlers::columnar_resolved_mutation::ColumnarResolvedUpdate {
                    collection: &record.collection,
                    rows: &rows,
                    moved,
                    system_from: record.system_from,
                    rls_write_check: &replay_check,
                    returning: None,
                    rls_filters: &[],
                },
                None,
            )
        } else {
            let mut pks: Vec<Value> = Vec::with_capacity(record.rows.len());
            for wal_row in &record.rows {
                let pk = match nodedb_types::value_from_msgpack(&wal_row.pk_msgpack) {
                    Ok(v) => v,
                    Err(e) => {
                        self.replay_record_rejected(
                            "columnar",
                            record_lsn,
                            None,
                            &format!(
                                "columnar resolved-row-set DML on '{}': malformed PK: {e}",
                                record.collection
                            ),
                        );
                        return Some(0);
                    }
                };
                pks.push(pk);
            }
            let plan = PhysicalPlan::Columnar(ColumnarOp::ResolvedDelete {
                collection: qualified,
                pks: pks.clone(),
                expected_versions: Vec::new(),
                system_from: record.system_from,
                rls_write_check: replay_check.clone(),
                provenance: record.provenance.clone(),
                returning: None,
                rls_filters: Vec::new(),
            });
            let task = Self::replay_task(
                tid,
                database_id,
                vshard_id,
                plan,
                Some(Lsn::new(record_lsn)),
            );
            // A sync delete replays through the gate, which restores the
            // stream's mark as the live apply set it.
            match &record.provenance {
                Some(prov) => self.execute_columnar_sync_delete(
                    &task,
                    &record.collection,
                    &pks,
                    record.system_from,
                    prov,
                ),
                None => self.execute_columnar_resolved_delete(
                    &task,
                    crate::data::executor::handlers::columnar_resolved_mutation::ColumnarResolvedDelete {
                        collection: &record.collection,
                        pks: &pks,
                        system_from: record.system_from,
                        returning: None,
                        rls_filters: &[],
                    },
                    None,
                ),
            }
        };

        if response.status != Status::Ok {
            self.replay_record_rejected(
                "columnar",
                record_lsn,
                response.error_code,
                &format!(
                    "columnar resolved-row-set DML replay on '{}' failed (update: {})",
                    record.collection, record.is_update
                ),
            );
            return Some(0);
        }
        Some(1)
    }
}

#[cfg(test)]
#[path = "wal_replay_columnar_dml_tests.rs"]
mod tests;
