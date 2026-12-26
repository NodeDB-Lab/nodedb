// SPDX-License-Identifier: BUSL-1.1

//! Statement-time staging for `ColumnarOp::Insert`.
//!
//! A columnar batch INSERT issued inside a `BEGIN..COMMIT` block is staged
//! here, one overlay `Put` per row, so a later same-transaction columnar
//! SELECT observes the newly inserted rows (read-your-own-writes) before
//! COMMIT. COMMIT resolves the staged rows into the transaction's redo record
//! (`resolve::columnar_image`), and every replica installs exactly those rows.
//!
//! Row identity: the overlay's identity side-map holds the row's primary-key
//! value when the schema declares one, else the decimal surrogate
//! (`columnar_row_identity`). The overlay slot itself is the surrogate,
//! matching `execute_columnar_scan` (`scan_memtable_rows_with_surrogates`).
//!
//! Row body encoding: each row's schema-ordered `Vec<Value>` is wrapped as a
//! `Value::Array` and encoded via `nodedb_types::value_to_msgpack` — decoded
//! the same way by `merge_overlay_into_columnar_scan` and by COMMIT resolve.
//!
//! Conflict intent: a row whose primary key this transaction already sees is
//! skipped under `ON CONFLICT DO NOTHING` and refuses the statement under a
//! declared natural primary key, the decisions the autocommit insert makes.
//!
//! ON CONFLICT DO UPDATE: the staged body is the MERGED row, not the submitted
//! one. The overlay exists to show what this transaction has written, and after
//! a conflict merge that is the stored row with the assignments applied. The
//! redo carries that merged row, so COMMIT persists exactly what a
//! same-transaction `SELECT` showed. The merge is resolved against this
//! transaction's own overlay first and the engine second, so an earlier
//! statement's staged row is the one it merges against.
//!
//! Row-level security: the write policy decides the batch here, at the
//! statement, not only at COMMIT — otherwise a refused row would be reported as
//! affected and be readable by this transaction until COMMIT failed. For
//! overwriting intents (`Insert` / `Put`) and `ON CONFLICT DO UPDATE`, the
//! policy evaluates both any existing row replaced at the key and the incoming
//! or merged post-image.
//!
//! Field coercion is `execute_columnar_insert`'s own (`schema_row_values`),
//! temporal checks included, so a staged row holds the values an autocommit
//! insert of the same row stores.

use std::collections::{HashMap, HashSet};

use nodedb_physical::physical_plan::{ColumnarInsertIntent, UpdateValue};
use nodedb_types::Surrogate;
use nodedb_types::value::Value;

use super::context::StageCtx;
use super::stage_columnar_admission::check_installable_rows;
use super::stage_columnar_overlay::{columnar_pk_columns, encode_optional_row_pk};
use super::stage_columnar_schema::columnar_row_identity;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_write::restore_ingest::schema_row_values;
use crate::data::executor::handlers::transaction::overlay::Staged;
use crate::data::executor::ingest_valid_time::{IngestTemporal, RowOrigin};
use crate::data::executor::task::ExecutionTask;
use crate::types::{TenantId, TxnId};

/// Inputs for [`CoreLoop::stage_columnar_insert`]. Bundled because the raw
/// parameter list exceeds the project's too-many-arguments bound.
pub(in crate::data::executor) struct StageColumnarInsertParams<'a> {
    pub task: &'a ExecutionTask,
    pub tid: u64,
    pub txn_id: TxnId,
    pub collection: &'a str,
    pub payload: &'a [u8],
    pub surrogates: &'a [Surrogate],
    pub schema_bytes: &'a [u8],
    /// What a row whose primary key already exists does: replace it, merge
    /// into it, stay out (`ON CONFLICT DO NOTHING`), or refuse the statement.
    pub intent: ColumnarInsertIntent,
    /// `ON CONFLICT (pk) DO UPDATE SET` assignments carried by the plan.
    /// Needed here only to resolve the row image the write policy decides —
    /// the merged row, not the submitted one. The staged body itself is
    /// unaffected.
    pub on_conflict_updates: &'a [(String, UpdateValue)],
    /// Compiled row-level-security WRITE predicate carried by the plan.
    /// Evaluated against both any replaced row at the key and the incoming
    /// or merged post-image.
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
}

impl CoreLoop {
    /// Stage a `ColumnarOp::Insert` batch: decode the payload, coerce each
    /// row to schema order, and stage one overlay `Put` per row keyed by its
    /// surrogate. Returns the shared `stage_count_response` shape
    /// (`{"affected": N}`) — the first key `extract_affected_count` checks.
    pub(in crate::data::executor) fn stage_columnar_insert(
        &mut self,
        params: StageColumnarInsertParams<'_>,
    ) -> Response {
        let StageColumnarInsertParams {
            task,
            tid,
            txn_id,
            collection,
            payload,
            surrogates,
            schema_bytes,
            intent,
            on_conflict_updates,
            rls_write_check,
        } = params;

        let ndb_rows: Vec<Value> = match nodedb_types::value_from_msgpack(payload) {
            Ok(Value::Array(arr)) => arr,
            Ok(v @ Value::Object(_)) => vec![v],
            Ok(_) => {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: "columnar insert: payload must be array or object".into(),
                    },
                );
            }
            Err(e) => {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("columnar insert: invalid payload: {e}"),
                    },
                );
            }
        };

        if ndb_rows.is_empty() {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: "empty payload".into(),
                },
            );
        }

        let bitemporal = self.is_bitemporal(task.request.database_id.as_u64(), tid, collection);
        let engine_key = (
            task.request.database_id,
            TenantId::new(tid),
            collection.to_string(),
        );
        // Registers the engine (schema-only, zero rows) when this is the
        // first insert ever seen for this collection on this core, so a
        // same-transaction SELECT resolves the same schema instead of
        // hitting the scan's "missing engine -> empty result" branch. See
        // `ensure_columnar_engine_schema` doc comment.
        let engine_preexisted = self.columnar_engines.contains_key(&engine_key);
        let created_schema = match self.ensure_columnar_engine_schema(
            &engine_key,
            collection,
            bitemporal,
            &ndb_rows[0],
            schema_bytes,
        ) {
            Ok(schema) => schema,
            Err(e) => return self.response_error(task, ErrorCode::from(e)),
        };
        // Track engines THIS transaction newly auto-created before any early
        // error return so rollback/reap drops phantom engines that never
        // received committed state, while flushed or populated committed
        // engines survive `drop_overlay_entry`.
        if !engine_preexisted {
            self.txn_created_columnar_engines
                .entry(txn_id)
                .or_default()
                .insert(engine_key.clone(), created_schema);
        }
        // The engine holds only committed columns. A staged row also carries
        // each column this transaction added, laid out after them.
        let schema = match self.columnar_txn_schema(&engine_key, Some(txn_id)) {
            Ok(Some(schema)) => schema,
            Ok(None) => {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("columnar engine of '{collection}' vanished while staging"),
                    },
                );
            }
            Err(e) => return self.response_error(task, ErrorCode::from(e)),
        };

        // Coerce every row, resolve the image it will actually persist, and let
        // the write policy decide all of them BEFORE the first
        // `stage_put`. A rejection must leave the overlay exactly as it
        // was, and must not have reported an affected count for a row the
        // transaction will never be allowed to keep.
        //
        // Resolving before staging means an ON CONFLICT row merges against the
        // state as of the start of THIS statement, so two rows of one `VALUES`
        // list that share a primary key both merge against the same prior row.
        // A prior STATEMENT's staged row is seen, because it is already in the
        // overlay. Splitting it the other way would make a refusal partially
        // durable in the overlay, which is the worse of the two.
        let mut overlay_idx = match self.columnar_overlay_index(txn_id, &engine_key, &schema) {
            Ok(idx) => idx,
            Err(e) => return self.response_error(task, e),
        };
        let has_pk = columnar_pk_columns(&schema).is_some();

        let mut resolved: Vec<(Surrogate, Option<Vec<u8>>, Vec<Value>)> =
            Vec::with_capacity(ndb_rows.len());
        let mut written_pks: HashSet<Vec<u8>> = HashSet::with_capacity(ndb_rows.len());
        let mut written_surrogates: HashSet<Surrogate> = HashSet::new();
        let merging = intent == ColumnarInsertIntent::Put && !on_conflict_updates.is_empty();
        let checks_replaced = matches!(
            intent,
            ColumnarInsertIntent::Insert | ColumnarInsertIntent::Put
        ) && !matches!(
            rls_write_check.decision(),
            nodedb_types::WriteGateDecision::AdmitAll
        );
        let track_prior = merging || checks_replaced;
        let mut batch_priors: HashMap<Vec<u8>, Vec<Value>> = HashMap::new();
        let mut replaced_priors: Vec<Vec<Value>> = Vec::new();
        let temporal = IngestTemporal {
            collection,
            bitemporal,
            origin: RowOrigin::Write,
        };

        for (row_idx, row) in ndb_rows.iter().enumerate() {
            let obj = match row {
                Value::Object(m) => m,
                _ => continue,
            };
            let sys_now = if bitemporal {
                self.columnar_system_ordinal(None, row_idx)
            } else {
                0
            };

            let mut values: Vec<Value> = match schema_row_values(&schema, &temporal, obj) {
                Ok(v) => v,
                Err(e) => return self.response_error(task, ErrorCode::from(e)),
            };
            if bitemporal
                && let Some(slot) = schema.ts_system_idx().and_then(|idx| values.get_mut(idx))
            {
                *slot = Value::Integer(sys_now);
            }

            let surrogate = match surrogates.get(row_idx).copied() {
                Some(s) => s,
                None => {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: "columnar insert: missing surrogate for staged row".into(),
                        },
                    );
                }
            };

            let pk_bytes = if has_pk {
                let Some(engine) = self.columnar_engines.get(&engine_key) else {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!(
                                "columnar engine of '{collection}' vanished while staging"
                            ),
                        },
                    );
                };
                match super::stage_columnar_schema::staged_row_pk(engine, &schema, &values) {
                    Ok(pk) => Some(pk),
                    Err(error) => return self.response_error(task, error),
                }
            } else {
                None
            };

            // Check PK conflicts in BASE ∪ OVERLAY by encoded primary key,
            // catching both rows moved onto this PK and rows moved away from it.
            if matches!(
                intent,
                ColumnarInsertIntent::InsertIfAbsent | ColumnarInsertIntent::InsertUnique
            ) {
                let exists = match &pk_bytes {
                    Some(pk) => {
                        written_pks.contains(pk)
                            || overlay_idx.pk_exists(self, txn_id, &engine_key, pk)
                    }
                    None => {
                        written_surrogates.contains(&surrogate)
                            || match self.staged_columnar_slot_exists(
                                txn_id,
                                &engine_key,
                                surrogate,
                            ) {
                                Ok(exists) => exists,
                                Err(error) => return self.response_error(task, error),
                            }
                    }
                };
                if exists {
                    if intent == ColumnarInsertIntent::InsertIfAbsent {
                        continue;
                    }
                    return self.response_error(
                        task,
                        crate::Error::RejectedConstraint {
                            collection: collection.to_string(),
                            constraint: "unique".to_string(),
                            detail: format!(
                                "duplicate primary key violates primary-key uniqueness on \
                                 '{collection}'"
                            ),
                        },
                    );
                }
            }
            if let Some(pk) = &pk_bytes {
                written_pks.insert(pk.clone());
            } else {
                written_surrogates.insert(surrogate);
            }

            let (image, staged_pk) = if track_prior && has_pk {
                let pk_bytes = pk_bytes.clone().unwrap_or_default();
                let prior = match batch_priors.get(&pk_bytes) {
                    Some(row) => Some(row.clone()),
                    None => match overlay_idx.prior_row(self, txn_id, &engine_key, &pk_bytes) {
                        Ok(prior) => prior,
                        Err(error) => return self.response_error(task, error),
                    },
                };
                if checks_replaced && let Some(prior_row) = prior.as_ref() {
                    replaced_priors.push(prior_row.clone());
                }
                let merged = if merging {
                    match self.merge_staged_columnar_image(
                        &engine_key,
                        &schema,
                        prior.as_deref(),
                        values,
                        on_conflict_updates,
                    ) {
                        Ok(image) => image,
                        Err(error) => return self.response_error(task, error),
                    }
                } else {
                    values
                };
                let post_pk = match encode_optional_row_pk(&schema, &merged, collection) {
                    Ok(pk) => pk,
                    Err(error) => return self.response_error(task, error),
                };
                batch_priors.insert(pk_bytes, merged.clone());
                (merged, post_pk)
            } else {
                (values, pk_bytes)
            };

            resolved.push((surrogate, staged_pk, image));
        }

        let rows = resolved.iter().map(|(_, _, row)| row.as_slice());
        if let Err(e) = check_installable_rows(collection, &schema, rows) {
            return self.response_error(task, e);
        }
        let geom_rows = resolved.iter().map(|(_, _, row)| row.as_slice());
        if let Err(e) = self.check_columnar_geometry_rows(task, &schema, collection, geom_rows) {
            return self.response_error(task, ErrorCode::from(e));
        }
        if let Err(response) = self.stage_admit_columnar_rows(
            task,
            rls_write_check,
            replaced_priors.iter().map(Vec::as_slice),
            &schema,
            tid,
            collection,
        ) {
            return response;
        }
        if let Err(response) = self.stage_admit_columnar_rows(
            task,
            rls_write_check,
            resolved.iter().map(|(_, _, row)| row.as_slice()),
            &schema,
            tid,
            collection,
        ) {
            return response;
        }
        for (_, _, row) in &resolved {
            if let Err(e) = self.check_columnar_constraints(
                task.request.database_id.as_u64(),
                tid,
                collection,
                &schema,
                row,
            ) {
                return self.response_error(task, e);
            }
        }

        let mut claimed = HashSet::with_capacity(resolved.len());
        let mut staged = 0usize;
        for (planner_surrogate, pk_bytes, values) in resolved {
            let (slot, wal_surrogate) = match self.resolve_columnar_write_slot(
                txn_id,
                &engine_key,
                &overlay_idx,
                &mut claimed,
                pk_bytes.as_deref(),
                planner_surrogate.as_u32(),
            ) {
                Ok(res) => res,
                Err(e) => return self.response_error(task, e),
            };
            let identity = columnar_row_identity(&schema, &values, slot);
            let body = match nodedb_types::value_to_msgpack(&Value::Array(values.clone())) {
                Ok(b) => b,
                Err(e) => {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("columnar insert: row encode failed: {e}"),
                        },
                    );
                }
            };

            let mut ctx = StageCtx::new(
                task,
                tid,
                txn_id,
                collection,
                identity,
                Surrogate::new(slot),
            );
            if let Some(wal) = wal_surrogate {
                ctx = ctx.with_wal_surrogate(Surrogate::new(wal));
            }
            if let Err(e) = self.stage_put(&ctx, body) {
                return self.response_error(task, e);
            }
            if let Some(pk) = pk_bytes {
                overlay_idx.live_puts_by_pk.insert(pk, (slot, values));
            }
            staged += 1;
        }

        self.stage_count_response(task, staged)
    }

    /// Fallback existence check for keyless columnar tables without primary-key columns.
    fn staged_columnar_slot_exists(
        &self,
        txn_id: TxnId,
        engine_key: &(nodedb_types::DatabaseId, TenantId, String),
        surrogate: Surrogate,
    ) -> Result<bool, ErrorCode> {
        if let Some(overlay) = self.txn_overlays.get(&txn_id) {
            return Ok(matches!(
                overlay
                    .get(engine_key, surrogate.as_u32())
                    .map_err(ErrorCode::from)?
                    .as_deref(),
                Some(Staged::Put(_))
            ));
        }
        Ok(false)
    }
}
