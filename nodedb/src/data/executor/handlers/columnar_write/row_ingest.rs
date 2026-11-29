// SPDX-License-Identifier: BUSL-1.1

//! Core row-ingest path: per-row value coercion, ON CONFLICT DO UPDATE merge
//! resolution, and the row-level `MutationEngine` insert call.

use std::borrow::Cow;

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
use super::restore_ingest::schema_row_values;
use super::schema::{ndb_field_to_value, row_values_to_object};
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
    /// Compiled row-level-security WRITE predicate carried by the plan. A real
    /// predicate only for the ON CONFLICT DO UPDATE shape, whose merged
    /// post-image the Control Plane could not see; a plain insert's rows were
    /// already decided at plan time.
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
    pub provenance: Option<&'a nodedb_types::sync::wire::SyncProvenance>,
    /// Whether the caller needs the stored post-image of every row that was
    /// actually written. Only a `RETURNING` clause sets this; the row images
    /// are cloned, so a plain insert must not pay for them.
    pub collect_stored_rows: bool,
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
    pub(super) geometry_rows: Vec<(PreparedGeometryRow, i64)>,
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
        let mut accepted_geometry = Vec::new();
        for ((row, result), geometry) in resolved.into_iter().zip(results).zip(geometry_rows) {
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
                accepted_geometry.push((geometry, sys_from));
            }
            if collect_stored_rows {
                stored_rows.push(row.values);
            }
        }

        Ok(RowIngestOutcome {
            accepted,
            stored_rows,
            geometry_rows: accepted_geometry,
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
        // Primary key → values of the latest earlier row of this batch. Kept
        // only for the intents whose checks read it: a merge reads the prior
        // row, and a unique insert reads the key alone.
        let mut batch_rows: std::collections::HashMap<Vec<u8>, Vec<Value>> =
            std::collections::HashMap::new();
        let mut batch_stamps = KeyStamps::default();
        let temporal = IngestTemporal {
            collection: &engine_key.2,
            bitemporal,
            origin: RowOrigin::Write,
        };

        for (row_idx, row) in ndb_rows.iter().enumerate() {
            // A row that is not an object has no fields to write. Skipping it
            // would report a statement that stored fewer rows than it sent.
            let nodedb_types::Value::Object(obj) = row else {
                let detail = format!(
                    "columnar insert into '{}': row {row_idx} is not an object",
                    engine_key.2
                );
                let response = match params.provenance {
                    Some(prov) => self.sync_reject_response(
                        task,
                        nodedb_types::sync::violation::ViolationType::ConstraintViolation {
                            detail,
                        },
                        prov,
                    ),
                    None => self.response_error(task, crate::Error::BadRequest { detail }),
                };
                return Err(response);
            };

            // Build Value slice in schema order. A row naming `_ts_system`
            // is refused, and a bitemporal row's `_ts_system` is stamped
            // below with a system-time ordinal.
            let mut values: Vec<Value> = match schema_row_values(schema, &temporal, obj) {
                Ok(v) => v,
                Err(e) => return Err(self.response_error(task, ErrorCode::from(e))),
            };
            // Every row's version takes a system-time ordinal. A bitemporal
            // row stamps it into `_ts_system` by the bitemporal rule. Any
            // other row takes its run's ordinal, which the engine raises per
            // key.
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

            let pk_bytes = if merging || unique {
                let engine = match self.columnar_engines.get(engine_key) {
                    Some(e) => e,
                    None => {
                        return Err(self.response_error(
                            task,
                            ErrorCode::Internal {
                                detail: "columnar engine vanished during insert".into(),
                            },
                        ));
                    }
                };
                match engine.encode_pk_from_row(&values) {
                    Ok(b) => b,
                    Err(e) => {
                        return Err(
                            self.response_error(task, ErrorCode::from(crate::Error::from(e)))
                        );
                    }
                }
            } else {
                Vec::new()
            };

            // Resolve the actual row to write: merged for ON CONFLICT DO
            // UPDATE, plain otherwise.
            let final_values: Vec<Value> = match intent {
                StampedIntent::Put if merging => {
                    // A prior row that does not read refuses the statement:
                    // merging against "no prior row" would insert a
                    // duplicate key.
                    let prior_row: Option<Cow<'_, [Value]>> = match batch_rows.get(&pk_bytes) {
                        Some(row) => Some(Cow::Borrowed(row)),
                        None => match self.read_columnar_row_by_pk(engine_key, &pk_bytes) {
                            Ok(row) => row.map(Cow::Owned),
                            Err(e) => return Err(self.response_error(task, e)),
                        },
                    };
                    match prior_row {
                        None => values,
                        Some(prior) => {
                            let mut merged = self.merge_on_conflict(
                                task,
                                schema,
                                &prior,
                                &values,
                                on_conflict_updates,
                            )?;
                            // The merged row is a new version: it carries this
                            // insert's stamp, never the prior row's.
                            keep_fresh_system_stamp(schema, &values, &mut merged);
                            check_merged_interval(&engine_key.2, schema, &merged)
                                .map_err(|e| self.response_error(task, crate::Error::from(e)))?;
                            merged
                        }
                    }
                }
                StampedIntent::Put
                | StampedIntent::Insert
                | StampedIntent::InsertIfAbsent
                | StampedIntent::InsertUnique => values,
            };

            // The row that will actually exist afterwards is decided here, not
            // at plan time: for an ON CONFLICT DO UPDATE the merged body only
            // exists once the stored row has been read. A rejection fails the
            // whole statement rather than skipping the row, which would report
            // a write that never happened.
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
            // A row over the row image limit refuses the statement before any
            // row is written.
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

            if merging {
                batch_rows.insert(pk_bytes, final_values.clone());
            } else if unique {
                batch_rows.insert(pk_bytes, Vec::new());
            }
            resolved.push(ResolvedRow {
                values: final_values,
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

/// Copy the incoming row's `_ts_system` stamp onto `merged`, the row an
/// `ON CONFLICT DO UPDATE` merge built from the prior row. A schema with no
/// `_ts_system` column is left as it is.
pub(in crate::data::executor) fn keep_fresh_system_stamp(
    schema: &ColumnarSchema,
    incoming: &[Value],
    merged: &mut [Value],
) {
    if let Some(idx) = schema.ts_system_idx()
        && let (Some(stamp), Some(slot)) = (incoming.get(idx), merged.get_mut(idx))
    {
        *slot = stamp.clone();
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
    surrogate: Option<Surrogate>,
    /// The system-time ordinal the row's version starts from.
    stamp: i64,
}

#[cfg(test)]
mod tests {
    use nodedb_physical::physical_plan::{ColumnarInsertIntent, ColumnarOp};
    use nodedb_types::{RlsWriteCheck, Value};

    use crate::bridge::envelope::{ErrorCode, Status};
    use crate::data::executor::core_loop::CoreLoop;
    use crate::data::executor::core_loop::tests::make_core_with_dir;
    use crate::data::executor::handlers::columnar_write::ColumnarInsertParams;
    use crate::data::executor::task::ExecutionTask;
    use crate::types::{DatabaseId, TenantId, VShardId};

    const TID: u64 = 1;
    const COLLECTION: &str = "unique_rows";

    fn task() -> ExecutionTask {
        CoreLoop::replay_task(
            TenantId::new(TID),
            DatabaseId::DEFAULT,
            VShardId::new(0),
            crate::bridge::envelope::PhysicalPlan::Columnar(ColumnarOp::Truncate {
                collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
                restart_identity: false,
                system_from: None,
                erase_history: false,
                provenance: None,
            }),
            None,
        )
    }

    fn row(id: &str) -> Value {
        Value::Object(std::collections::HashMap::from([
            ("id".to_string(), Value::String(id.into())),
            ("v".to_string(), Value::Integer(1)),
        ]))
    }

    fn schema_bytes() -> Vec<u8> {
        use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::String).with_primary_key(),
            ColumnDef::required("v", ColumnType::Int64),
        ])
        .expect("valid schema");
        zerompk::to_msgpack_vec(&schema).expect("encode schema")
    }

    fn insert(
        core: &mut CoreLoop,
        intent: ColumnarInsertIntent,
        rows: Vec<Value>,
    ) -> crate::bridge::envelope::Response {
        let payload = nodedb_types::value_to_msgpack(&Value::Array(rows)).expect("encode rows");
        let schema = schema_bytes();
        core.execute_columnar_insert(
            &task(),
            ColumnarInsertParams {
                collection: COLLECTION,
                payload: &payload,
                format: "msgpack",
                intent,
                on_conflict_updates: &[],
                surrogates: &[],
                schema_bytes: &schema,
                provenance: None,
                system_from: None,
                restored_versions: &[],
                rls_write_check: &RlsWriteCheck::already_decided_elsewhere(),
                returning: None,
                rls_filters: &[],
                spatial_undo: None,
            },
        )
    }

    fn live_rows(core: &CoreLoop) -> usize {
        core.columnar_engines
            .get(&(
                DatabaseId::DEFAULT,
                TenantId::new(TID),
                COLLECTION.to_string(),
            ))
            .map_or(0, |e| e.live_row_count())
    }

    /// The funnel cancels the batch's record on a unique refusal, so the
    /// refusal must leave no row of the batch behind.
    #[test]
    fn a_duplicate_key_late_in_a_unique_batch_writes_no_row() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let seeded = insert(&mut core, ColumnarInsertIntent::Insert, vec![row("a")]);
        assert_eq!(seeded.status, Status::Ok, "{:?}", seeded.error_code);

        let refused = insert(
            &mut core,
            ColumnarInsertIntent::InsertUnique,
            vec![row("b"), row("a")],
        );

        assert!(matches!(
            refused.error_code.as_deref(),
            Some(ErrorCode::RejectedConstraint { .. })
        ));
        assert_eq!(
            live_rows(&core),
            1,
            "the row before the duplicate is not written"
        );
    }

    /// An upsert whose prior row lives in a flushed segment that does not
    /// read is refused. Reading the corrupt row as absent would insert a
    /// second row under the same key.
    #[test]
    fn an_upsert_over_a_corrupt_prior_row_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let seeded = insert(&mut core, ColumnarInsertIntent::Insert, vec![row("a")]);
        assert_eq!(seeded.status, Status::Ok, "{:?}", seeded.error_code);

        // Flush row "a" out of the memtable, then hold segment bytes that do
        // not open in its place.
        let key = (
            DatabaseId::DEFAULT,
            TenantId::new(TID),
            COLLECTION.to_string(),
        );
        let engine = core.columnar_engines.get_mut(&key).expect("engine");
        let segment_id = engine.next_segment_id();
        let _drained = engine.memtable_mut().drain_optimized();
        let sidecar = engine.memtable_surrogates().to_vec();
        engine.on_memtable_flushed(segment_id).expect("flush");
        core.columnar_flushed_segments
            .insert(key.clone(), vec![Vec::new()]);
        core.columnar_flushed_surrogates.insert(key, vec![sidecar]);
        let before = live_rows(&core);

        let payload =
            nodedb_types::value_to_msgpack(&Value::Array(vec![row("a")])).expect("encode rows");
        let schema = schema_bytes();
        let updates = vec![(
            "v".to_string(),
            nodedb_physical::physical_plan::UpdateValue::Literal(
                nodedb_types::value_to_msgpack(&Value::Integer(2)).expect("encode"),
            ),
        )];
        let refused = core.execute_columnar_insert(
            &task(),
            ColumnarInsertParams {
                collection: COLLECTION,
                payload: &payload,
                format: "msgpack",
                intent: ColumnarInsertIntent::Put,
                on_conflict_updates: &updates,
                surrogates: &[],
                schema_bytes: &schema,
                provenance: None,
                system_from: None,
                restored_versions: &[],
                rls_write_check: &RlsWriteCheck::already_decided_elsewhere(),
                returning: None,
                rls_filters: &[],
                spatial_undo: None,
            },
        );

        assert_ne!(refused.status, Status::Ok, "the upsert is refused");
        assert_eq!(live_rows(&core), before);
        let bound = core
            .columnar_engines
            .get(&(
                DatabaseId::DEFAULT,
                TenantId::new(TID),
                COLLECTION.to_string(),
            ))
            .expect("engine")
            .pk_index()
            .get(&nodedb_columnar::pk_index::encode_pk(&Value::String(
                "a".into(),
            )))
            .copied()
            .expect("key stays bound");
        assert_eq!(
            bound.segment_id, segment_id,
            "the key still names the flushed row: no replacement row was written"
        );
    }

    #[test]
    fn a_key_repeated_inside_a_unique_batch_writes_no_row() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());

        let refused = insert(
            &mut core,
            ColumnarInsertIntent::InsertUnique,
            vec![row("c"), row("c")],
        );

        assert!(matches!(
            refused.error_code.as_deref(),
            Some(ErrorCode::RejectedConstraint { .. })
        ));
        assert_eq!(live_rows(&core), 0);
    }

    const DECIMAL_COLLECTION: &str = "decimal_rows";

    /// Insert `amount` text into `decimal_rows`, declared
    /// `id TEXT PRIMARY KEY, amount DECIMAL`.
    fn insert_amount(
        core: &mut CoreLoop,
        id: &str,
        amount: &str,
    ) -> crate::bridge::envelope::Response {
        use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::String).with_primary_key(),
            ColumnDef::required("amount", ColumnType::Decimal(None)),
        ])
        .expect("valid schema");
        let schema = zerompk::to_msgpack_vec(&schema).expect("encode schema");
        let row = Value::Object(std::collections::HashMap::from([
            ("id".to_string(), Value::String(id.into())),
            ("amount".to_string(), Value::String(amount.into())),
        ]));
        let payload =
            nodedb_types::value_to_msgpack(&Value::Array(vec![row])).expect("encode rows");
        core.execute_columnar_insert(
            &task(),
            ColumnarInsertParams {
                collection: DECIMAL_COLLECTION,
                payload: &payload,
                format: "msgpack",
                intent: ColumnarInsertIntent::Insert,
                on_conflict_updates: &[],
                surrogates: &[],
                schema_bytes: &schema,
                provenance: None,
                system_from: None,
                restored_versions: &[],
                rls_write_check: &RlsWriteCheck::already_decided_elsewhere(),
                returning: None,
                rls_filters: &[],
                spatial_undo: None,
            },
        )
    }

    fn decimal_engine(core: &CoreLoop) -> Option<&nodedb_columnar::MutationEngine> {
        core.columnar_engines.get(&(
            DatabaseId::DEFAULT,
            TenantId::new(TID),
            DECIMAL_COLLECTION.to_string(),
        ))
    }

    /// Text `"1.50"` into a DECIMAL column stores the Decimal 1.50 exactly,
    /// scale included. Text that is no decimal is refused before the batch
    /// mutates anything.
    #[test]
    fn decimal_text_coerces_exactly_and_invalid_text_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());

        let stored = insert_amount(&mut core, "a", "1.50");
        assert_eq!(stored.status, Status::Ok, "{:?}", stored.error_code);
        let engine = decimal_engine(&core).expect("collection created");
        let row = engine
            .memtable()
            .get_row(0)
            .expect("row reads")
            .expect("row present");
        let amount = row
            .iter()
            .find_map(|cell| match cell {
                Value::Decimal(d) => Some(*d),
                _ => None,
            })
            .expect("amount stored as a Decimal");
        assert_eq!(amount.to_string(), "1.50");
        assert_eq!(amount.scale(), 2);
        assert_eq!(engine.live_row_count(), 1);

        let refused = insert_amount(&mut core, "b", "one fifty");
        assert_eq!(
            refused.status,
            Status::Error,
            "invalid DECIMAL text is refused"
        );
        assert_eq!(
            decimal_engine(&core)
                .expect("collection kept")
                .live_row_count(),
            1,
            "the refused batch mutates nothing"
        );
    }

    /// A composite key decides uniqueness on every key column: rows that
    /// share one key column are distinct, and only the full key repeats.
    #[test]
    fn a_unique_insert_keys_on_every_column_of_a_composite_key() {
        use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("region", ColumnType::String).with_primary_key(),
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ])
        .expect("valid schema");
        let schema = zerompk::to_msgpack_vec(&schema).expect("encode schema");
        let composite = |region: &str, id: i64| {
            Value::Object(std::collections::HashMap::from([
                ("region".to_string(), Value::String(region.into())),
                ("id".to_string(), Value::Integer(id)),
            ]))
        };
        let mut unique = |rows: Vec<Value>| {
            let payload = nodedb_types::value_to_msgpack(&Value::Array(rows)).expect("encode rows");
            core.execute_columnar_insert(
                &task(),
                ColumnarInsertParams {
                    collection: COLLECTION,
                    payload: &payload,
                    format: "msgpack",
                    intent: ColumnarInsertIntent::InsertUnique,
                    on_conflict_updates: &[],
                    surrogates: &[],
                    schema_bytes: &schema,
                    provenance: None,
                    system_from: None,
                    restored_versions: &[],
                    rls_write_check: &RlsWriteCheck::already_decided_elsewhere(),
                    returning: None,
                    rls_filters: &[],
                    spatial_undo: None,
                },
            )
        };

        let shared_region = unique(vec![composite("eu", 1), composite("eu", 2)]);
        assert_eq!(
            shared_region.status,
            Status::Ok,
            "{:?}",
            shared_region.error_code
        );
        let repeated = unique(vec![composite("eu", 1)]);
        assert!(matches!(
            repeated.error_code.as_deref(),
            Some(ErrorCode::RejectedConstraint { .. })
        ));
        assert_eq!(live_rows(&core), 2);
    }
}
