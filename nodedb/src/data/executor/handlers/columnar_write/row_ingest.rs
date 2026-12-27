// SPDX-License-Identifier: BUSL-1.1

//! Core row-ingest path: per-row value coercion, ON CONFLICT DO UPDATE merge
//! resolution, and the row-level `MutationEngine` insert call.

use nodedb_columnar::{BatchConflict, BatchRow};
use nodedb_types::columnar::{ColumnarSchema, RestoredVersion};
use nodedb_types::surrogate::Surrogate;
use nodedb_types::value::Value;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::bitemporal_time::KeyStamps;
use crate::data::executor::handlers::upsert::apply_on_conflict_updates;
use crate::data::executor::ingest_valid_time::{IngestTemporal, RowOrigin, check_merged_interval};
use crate::data::executor::task::ExecutionTask;
use nodedb_physical::physical_plan::ColumnarInsertIntent;
use nodedb_physical::physical_plan::document::UpdateValue;

use super::geometry_prepare::PreparedGeometryRow;
use super::keep_fresh_system_stamp;
use super::replaced_row::ColumnarReplacedRowCheck;
use super::restore_ingest::schema_row_values;
use super::schema::{ndb_field_to_value, row_values_to_object};
use super::search_index::ColumnarSearchRow;
use super::system_stamp::RowStampInput;

/// Parameters for [`CoreLoop::insert_columnar_rows`].
pub(in crate::data::executor) struct RowIngestParams<'a> {
    pub engine_key: &'a (nodedb_types::DatabaseId, crate::types::TenantId, String),
    pub schema: &'a ColumnarSchema,
    pub bitemporal: bool,
    /// System-time ordinal of the batch's first row
    /// (`ColumnarOp::Insert::system_from`).
    pub system_from: Option<i64>,
    pub intent: ColumnarInsertIntent,
    pub on_conflict_updates: &'a [(String, UpdateValue)],
    pub surrogates: &'a [Surrogate],
    pub ndb_rows: &'a [nodedb_types::Value],
    /// The stamps of each row of a RESTORE re-issue, index-aligned with
    /// `ndb_rows` (`ColumnarOp::Insert::restored_versions`). Empty for every
    /// other insert.
    pub restored_versions: &'a [RestoredVersion],
    /// Compiled row-level-security WRITE predicate carried by the plan.
    /// Evaluated against both any replaced row at the target key and the new
    /// or merged post-image.
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
    pub provenance: Option<&'a nodedb_types::sync::wire::SyncProvenance>,
    /// Whether the caller needs the stored post-image of every row that was
    /// actually written. Only a `RETURNING` clause sets this; the row images
    /// are cloned, so a plain insert must not pay for them.
    pub collect_stored_rows: bool,
    /// Whether an Event Plane consumer reads this collection, requiring
    /// `(prior, new_row)` event capture for accepted rows.
    pub collect_events: bool,
}

/// One accepted row's event payload captured during ingest.
pub(in crate::data::executor) struct ColumnarIngestEventRow {
    pub prior: Option<Vec<Value>>,
    pub new_row: Vec<Value>,
    pub surrogate: Option<Surrogate>,
}

/// What an ingest run produced: how many rows landed, and — when the caller
/// asked — the exact schema-ordered values that landed for each.
///
/// The two are reported together because they answer the same question and
/// must never disagree: a row that was skipped is neither counted nor
/// returned.
pub(in crate::data::executor) struct RowIngestOutcome {
    pub accepted: u64,
    /// Schema-ordered stored values, one entry per accepted row, in insert
    /// order. Empty unless `collect_stored_rows` was set.
    pub stored_rows: Vec<Vec<Value>>,
    pub event_rows: Vec<ColumnarIngestEventRow>,
    pub(super) geometry_rows: Vec<(PreparedGeometryRow, i64, Option<i64>)>,
    pub(super) search_rows: Vec<ColumnarSearchRow>,
}

impl CoreLoop {
    /// Insert each row in `params.ndb_rows` into the columnar engine at
    /// `params.engine_key`, applying intent-specific ON CONFLICT semantics
    /// (upsert-overwrite for `Insert` and `Put`, silent skip for
    /// `InsertIfAbsent`, merge-via-`apply_on_conflict_updates` for `Put`
    /// with non-empty `on_conflict_updates`, `RejectedConstraint` error for
    /// `InsertUnique` on a PK the index or an earlier row of the batch
    /// already carries).
    ///
    /// Every row is resolved and checked before any row is written. The
    /// engine then writes the whole batch or none of it, so a refusal at any
    /// stage applies nothing. Returns the accepted row count (and, on
    /// request, the stored post-images), or `Err(Response)` on the first
    /// error.
    ///
    /// A RESTORE re-issue installs each row at its carried stamps instead
    /// (`install_restored_columnar_rows`).
    pub(in crate::data::executor) fn insert_columnar_rows(
        &mut self,
        task: &ExecutionTask,
        params: RowIngestParams<'_>,
    ) -> Result<RowIngestOutcome, Response> {
        let intent = match params.intent {
            ColumnarInsertIntent::Restore => {
                return self.install_restored_columnar_rows(task, &params);
            }
            ColumnarInsertIntent::Insert => StampedIntent::Insert,
            ColumnarInsertIntent::InsertIfAbsent => StampedIntent::InsertIfAbsent,
            ColumnarInsertIntent::Put => StampedIntent::Put,
            ColumnarInsertIntent::InsertUnique => StampedIntent::InsertUnique,
        };
        let resolved = self.resolve_columnar_rows(task, &params, intent)?;
        let RowIngestParams {
            engine_key,
            collect_stored_rows,
            collect_events,
            ..
        } = params;
        let conflict = match intent {
            StampedIntent::InsertIfAbsent => BatchConflict::Skip,
            StampedIntent::InsertUnique | StampedIntent::Insert | StampedIntent::Put => {
                BatchConflict::Upsert
            }
        };

        let geometry_rows = {
            let engine = self.columnar_engines.get(engine_key).ok_or_else(|| {
                self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: "columnar engine vanished during geometry preparation".into(),
                    },
                )
            })?;
            let mut seen = std::collections::HashSet::new();
            let mut candidates = Vec::with_capacity(resolved.len());
            for row in &resolved {
                let skipped = if conflict == BatchConflict::Skip {
                    let pk = engine
                        .encode_pk_from_row(&row.values)
                        .map_err(|error| self.response_error(task, crate::Error::from(error)))?;
                    engine.pk_index().contains(&pk) || !seen.insert(pk)
                } else {
                    false
                };
                candidates.push((!skipped).then_some(row.values.as_slice()));
            }
            self.prepare_columnar_geometry(task, params.schema, &engine_key.2, candidates)
                .map_err(|error| self.response_error(task, error))?
        };

        let collect_search = self.columnar_needs_search_index(
            engine_key.0.as_u64(),
            engine_key.1.as_u64(),
            &engine_key.2,
            params.schema,
        );
        let Some(engine) = self.columnar_engines.get_mut(engine_key) else {
            return Err(self.response_error(
                task,
                ErrorCode::Internal {
                    detail: "columnar engine vanished during insert".into(),
                },
            ));
        };
        let batch = resolved.iter().map(|row| BatchRow {
            values: &row.values,
            surrogate: row.surrogate,
            stamp: row.stamp,
        });
        let results = match engine.insert_batch(batch, conflict) {
            Ok(results) => results,
            Err(e) => {
                return Err(self.response_error(task, ErrorCode::from(crate::Error::from(e))));
            }
        };

        // A skipped row returns an EMPTY `wal_records`: the engine's no-op
        // signal, and the only way to tell a skip from a write. A skipped
        // row is neither counted nor returned, as it was never stored.
        let mut accepted = 0u64;
        let mut stored_rows: Vec<Vec<Value>> = Vec::new();
        let mut event_rows: Vec<ColumnarIngestEventRow> = Vec::new();
        let mut accepted_geometry = Vec::new();
        let mut search_rows = Vec::new();
        for ((mut row, result), geometry) in resolved.into_iter().zip(results).zip(geometry_rows) {
            let Some(sys_from) = result.wal_records.iter().find_map(|record| match record {
                nodedb_columnar::wal_record::ColumnarWalRecord::InsertRow { sys_from, .. } => {
                    Some(*sys_from)
                }
                _ => None,
            }) else {
                continue;
            };
            accepted += 1;
            if let Some(geometry) = geometry {
                accepted_geometry.push((geometry, sys_from, None));
            }
            ColumnarSearchRow::push_if_enabled(
                &mut search_rows,
                collect_search,
                collect_stored_rows || collect_events,
                row.surrogate,
                &mut row.values,
                sys_from,
            );
            if collect_events {
                let new_row = if collect_stored_rows {
                    row.values.clone()
                } else {
                    std::mem::take(&mut row.values)
                };
                event_rows.push(ColumnarIngestEventRow {
                    prior: row.prior,
                    new_row,
                    surrogate: row.surrogate,
                });
            }
            if collect_stored_rows {
                stored_rows.push(row.values);
            }
        }

        Ok(RowIngestOutcome {
            accepted,
            stored_rows,
            event_rows,
            geometry_rows: accepted_geometry,
            search_rows,
        })
    }

    /// Resolve every row of the batch to the values it writes, and run every
    /// check a row can fail, without writing anything.
    ///
    /// An ON CONFLICT DO UPDATE merge reads the prior row from the earlier rows
    /// of this batch first, then from the engine: the same prior a
    /// row-by-row write reads.
    fn resolve_columnar_rows(
        &mut self,
        task: &ExecutionTask,
        params: &RowIngestParams<'_>,
        intent: StampedIntent,
    ) -> Result<Vec<ResolvedRow>, Response> {
        let RowIngestParams {
            engine_key,
            schema,
            bitemporal,
            system_from,
            on_conflict_updates,
            surrogates,
            ndb_rows,
            rls_write_check,
            ..
        } = *params;
        let mut resolved: Vec<ResolvedRow> = Vec::with_capacity(ndb_rows.len());
        let merging = intent == StampedIntent::Put && !on_conflict_updates.is_empty();
        let unique = intent == StampedIntent::InsertUnique;
        let collect_prior =
            params.collect_events && matches!(intent, StampedIntent::Insert | StampedIntent::Put);
        let checks_replaced = matches!(intent, StampedIntent::Insert | StampedIntent::Put)
            && !matches!(
                rls_write_check.decision(),
                nodedb_types::WriteGateDecision::AdmitAll
            );
        let track_batch = merging || checks_replaced || collect_prior;
        // Primary key → values of the latest earlier row of this batch.
        let mut batch_rows: std::collections::HashMap<Vec<u8>, Vec<Value>> =
            std::collections::HashMap::new();
        let mut batch_stamps = KeyStamps::default();
        let temporal = IngestTemporal {
            collection: &engine_key.2,
            bitemporal,
            origin: RowOrigin::Write,
        };
        let replaced_check = ColumnarReplacedRowCheck {
            engine_key,
            schema,
            rls_write_check,
            tid: task.request.tenant_id.as_u64(),
            collection: engine_key.2.as_str(),
        };

        for (row_idx, row) in ndb_rows.iter().enumerate() {
            let nodedb_types::Value::Object(obj) = row else {
                let detail = format!(
                    "columnar insert into '{}': row {row_idx} is not an object",
                    engine_key.2
                );
                let response = match params.provenance.filter(|prov| prov.producer_id != 0) {
                    Some(prov) => self.sync_reject_response(
                        task,
                        nodedb_types::sync::violation::ViolationType::SchemaViolation {
                            field: engine_key.2.clone(),
                            reason: detail,
                        },
                        prov,
                    ),
                    None => self.response_error(task, crate::Error::BadRequest { detail }),
                };
                return Err(response);
            };

            let mut values: Vec<Value> = match schema_row_values(schema, &temporal, obj) {
                Ok(v) => v,
                Err(e) => return Err(self.response_error(task, ErrorCode::from(e))),
            };
            let stamp = if bitemporal {
                let stamp = match self.columnar_row_stamp(
                    RowStampInput {
                        engine_key,
                        schema,
                        system_from,
                        row_idx,
                        values: &values,
                    },
                    &mut batch_stamps,
                ) {
                    Ok(stamp) => stamp,
                    Err(e) => return Err(self.response_error(task, ErrorCode::from(e))),
                };
                if let Some(slot) = schema.ts_system_idx().and_then(|idx| values.get_mut(idx)) {
                    *slot = Value::Integer(stamp);
                }
                stamp
            } else {
                self.columnar_system_ordinal(system_from, row_idx)
            };

            let pk_bytes = if track_batch || unique {
                match self.encode_columnar_pk(engine_key, &values) {
                    Ok(b) => b,
                    Err(e) => return Err(self.response_error(task, ErrorCode::from(e))),
                }
            } else {
                Vec::new()
            };

            let (final_values, event_prior): (Vec<Value>, Option<Vec<Value>>) = if track_batch {
                // Read corrupt/unreadable prior rows loudly so an upsert never
                // inserts a duplicate key or skips write-policy enforcement.
                let prior_row =
                    match self.read_prior_columnar_row(engine_key, &pk_bytes, &batch_rows) {
                        Ok(row) => row,
                        Err(e) => return Err(self.response_error(task, e)),
                    };
                if checks_replaced
                    && let Err(e) =
                        self.admit_replaced_columnar_row(&replaced_check, prior_row.as_deref())
                {
                    return Err(self.response_error(task, e));
                }
                let event_prior = if collect_prior {
                    prior_row.clone()
                } else {
                    None
                };
                let final_values = match prior_row {
                    Some(prior) if merging => {
                        let mut merged = self.merge_on_conflict(
                            task,
                            schema,
                            &prior,
                            &values,
                            on_conflict_updates,
                        )?;
                        keep_fresh_system_stamp(schema, &values, &mut merged);
                        check_merged_interval(&engine_key.2, schema, &merged)
                            .map_err(|e| self.response_error(task, crate::Error::from(e)))?;
                        merged
                    }
                    _ => values,
                };
                (final_values, event_prior.map(|c| c.into_owned()))
            } else {
                (values, None)
            };

            // Evaluate the row that will persist (and fail closed on
            // `PendingInjection` even on fresh rows or non-overwrite intents).
            if let Err(error) = crate::data::executor::handlers::rls_write_gate::admit_columnar_row(
                rls_write_check,
                &final_values,
                schema,
                task.request.tenant_id.as_u64(),
                engine_key.2.as_str(),
                &self.crs_context(),
            ) {
                return Err(self.response_error(task, error));
            }
            if let Err(error) = self.check_columnar_constraints(
                engine_key.0.as_u64(),
                engine_key.1.as_u64(),
                engine_key.2.as_str(),
                schema,
                &final_values,
            ) {
                return Err(self.response_error(task, error));
            }
            if let Err(error) = crate::data::executor::row_image_native::check_columnar_row(
                engine_key.2.as_str(),
                schema,
                &final_values,
            ) {
                return Err(self.response_error(task, error));
            }

            if unique {
                let taken = batch_rows.contains_key(&pk_bytes)
                    || self
                        .columnar_engines
                        .get(engine_key)
                        .is_some_and(|e| e.pk_index().contains(&pk_bytes));
                if taken {
                    let key_desc = schema
                        .columns
                        .iter()
                        .zip(final_values.iter())
                        .filter(|(col, _)| col.primary_key)
                        .map(|(col, v)| format!("{}={v}", col.name))
                        .collect::<Vec<_>>()
                        .join(", ");
                    return Err(self.response_error(
                        task,
                        crate::Error::RejectedConstraint {
                            collection: engine_key.2.clone(),
                            constraint: "unique".to_string(),
                            detail: format!(
                                "duplicate key value '{key_desc}' violates primary-key \
                                 uniqueness on '{}'",
                                engine_key.2
                            ),
                        },
                    ));
                }
            }

            if track_batch {
                batch_rows.insert(pk_bytes, final_values.clone());
            } else if unique {
                batch_rows.insert(pk_bytes, Vec::new());
            }
            resolved.push(ResolvedRow {
                values: final_values,
                prior: event_prior,
                surrogate: surrogates.get(row_idx).copied(),
                stamp,
            });
        }
        Ok(resolved)
    }

    /// Merge an incoming row into its prior row by the ON CONFLICT DO UPDATE
    /// assignments.
    fn merge_on_conflict(
        &self,
        task: &ExecutionTask,
        schema: &ColumnarSchema,
        prior: &[Value],
        values: &[Value],
        on_conflict_updates: &[(String, UpdateValue)],
    ) -> Result<Vec<Value>, Response> {
        let existing_val = row_values_to_object(schema, prior);
        let excluded_val = row_values_to_object(schema, values);
        let merged = match apply_on_conflict_updates(
            existing_val,
            &excluded_val,
            on_conflict_updates,
            &self.crs_context(),
        ) {
            Ok(v) => v,
            Err(e) => return Err(self.response_error(task, e)),
        };
        let merged_obj = match merged {
            nodedb_types::Value::Object(m) => m,
            _ => {
                return Err(self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: "merged ON CONFLICT value was not an object".into(),
                    },
                ));
            }
        };
        schema
            .columns
            .iter()
            .map(|col| ndb_field_to_value(merged_obj.get(&col.name), col))
            .collect::<Result<Vec<Value>, crate::Error>>()
            .map_err(|e| self.response_error(task, ErrorCode::from(e)))
    }
}

/// The intent of a batch the stamp rule stamps: every
/// [`ColumnarInsertIntent`] but a RESTORE re-issue, which installs each row
/// at its carried stamps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StampedIntent {
    Insert,
    InsertIfAbsent,
    Put,
    InsertUnique,
}

/// One batch row resolved to the values it writes.
struct ResolvedRow {
    values: Vec<Value>,
    prior: Option<Vec<Value>>,
    surrogate: Option<Surrogate>,
    /// The system-time ordinal the row's version starts from.
    stamp: i64,
}

#[cfg(test)]
#[path = "row_ingest_tests.rs"]
mod tests;
