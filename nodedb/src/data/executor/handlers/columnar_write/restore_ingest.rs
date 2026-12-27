// SPDX-License-Identifier: BUSL-1.1

//! The RESTORE re-issue ingest (`ColumnarInsertIntent::Restore`): every row
//! installs at the `sys_from` and `sys_to` its `restored_versions` entry
//! carries, so the restored history equals the backed-up one. A clone copy
//! carries the same intent, with each entry marked `clone_copy`: its row
//! installs only where its key holds no version.
//!
//! The rows arrive ascending by `sys_from`. The engine installs them in that
//! order, which rebuilds each key's current row, its chain of ended versions,
//! and its closed-key binding. The stamps fold into the shared clock, so a
//! write after the restore stamps above every restored version.

use std::collections::HashMap;

use nodedb_columnar::InstallRow;
use nodedb_types::columnar::ColumnarSchema;
use nodedb_types::columnar::schema::{TS_SYSTEM, TS_VALID_FROM, TS_VALID_UNTIL};
use nodedb_types::value::Value;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::ingest_valid_time::{IngestTemporal, RowOrigin, value_time};
use crate::data::executor::task::ExecutionTask;

use super::row_ingest::{RowIngestOutcome, RowIngestParams};
use super::schema::ndb_field_to_value;
use super::search_index::ColumnarSearchRow;

impl CoreLoop {
    /// Install every row of a RESTORE re-issue at its carried stamps, or
    /// none of them.
    ///
    /// `Err(Response)` when the stamps do not align with the rows, a row is
    /// not an object, a cell does not coerce to its column, or the engine
    /// refuses a version.
    pub(super) fn install_restored_columnar_rows(
        &mut self,
        task: &ExecutionTask,
        params: &RowIngestParams<'_>,
    ) -> Result<RowIngestOutcome, Response> {
        let RowIngestParams {
            engine_key,
            schema,
            bitemporal,
            surrogates,
            ndb_rows,
            restored_versions,
            collect_stored_rows,
            ..
        } = *params;
        if restored_versions.len() != ndb_rows.len() {
            return Err(self.response_error(
                task,
                crate::Error::BadRequest {
                    detail: format!(
                        "restore into columnar '{}': {} rows carry {} version stamps; every \
                         restored row carries the stamps its original writes took",
                        engine_key.2,
                        ndb_rows.len(),
                        restored_versions.len()
                    ),
                },
            ));
        }

        // A restored version carries its own stamps, so its `_ts_system`
        // and its interval stand as stored.
        let temporal = IngestTemporal {
            collection: &engine_key.2,
            bitemporal,
            origin: RowOrigin::Stored,
        };
        let mut rows: Vec<Vec<Value>> = Vec::with_capacity(ndb_rows.len());
        for (row_idx, (row, version)) in ndb_rows.iter().zip(restored_versions).enumerate() {
            let Value::Object(obj) = row else {
                return Err(self.response_error(
                    task,
                    crate::Error::BadRequest {
                        detail: format!(
                            "restore into columnar '{}': row {row_idx} is not an object",
                            engine_key.2
                        ),
                    },
                ));
            };
            let mut values = schema_row_values(schema, &temporal, obj)
                .map_err(|e| self.response_error(task, ErrorCode::from(e)))?;
            // A bitemporal version's `_ts_system` is its `sys_from`.
            if bitemporal
                && let Some(slot) = schema.ts_system_idx().and_then(|idx| values.get_mut(idx))
            {
                *slot = Value::Integer(version.sys_from);
            }
            self.observe_bitemporal_ordinal(version.sys_to.unwrap_or(version.sys_from));
            rows.push(values);
        }

        let geometry_rows = {
            let engine = self.columnar_engines.get(engine_key).ok_or_else(|| {
                self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: "columnar engine vanished during restore preparation".into(),
                    },
                )
            })?;
            let mut seen = std::collections::HashSet::new();
            let mut candidates = Vec::with_capacity(rows.len());
            for (values, version) in rows.iter().zip(restored_versions) {
                let pk = engine
                    .encode_pk_from_row(values)
                    .map_err(|error| self.response_error(task, crate::Error::from(error)))?;
                let occupied = engine.pk_index().contains(&pk)
                    || engine.closed_location(&pk).is_some()
                    || !engine.version_chains().get(&pk).is_empty()
                    || seen.contains(&pk);
                let skipped = version.clone_copy && occupied;
                if !skipped {
                    seen.insert(pk);
                }
                candidates.push((!skipped).then_some(values.as_slice()));
            }
            self.prepare_columnar_search(
                engine_key.0.as_u64(),
                engine_key.1.as_u64(),
                &engine_key.2,
                schema,
                // Ended versions are restored but never indexed.
                candidates
                    .iter()
                    .zip(restored_versions)
                    .map(|(candidate, version)| candidate.filter(|_| version.sys_to.is_none())),
            )
            .map_err(|error| self.response_error(task, error))?;
            self.prepare_columnar_geometry(task, schema, &engine_key.2, candidates)
                .map_err(|error| self.response_error(task, error))?
        };

        let collect_search = self.columnar_needs_search_index(
            engine_key.0.as_u64(),
            engine_key.1.as_u64(),
            &engine_key.2,
            schema,
        );
        let insert_undo = collect_search.then(|| {
            self.capture_columnar_insert_undo(
                engine_key,
                rows.iter().map(Vec::as_slice),
                params.intent,
            )
        });
        let Some(engine) = self.columnar_engines.get_mut(engine_key) else {
            return Err(self.response_error(
                task,
                ErrorCode::Internal {
                    detail: "columnar engine vanished during restore".into(),
                },
            ));
        };
        let install =
            rows.iter()
                .zip(restored_versions)
                .enumerate()
                .map(|(row_idx, (values, version))| InstallRow {
                    values,
                    surrogate: surrogates.get(row_idx).copied(),
                    sys_from: version.sys_from,
                    sys_to: version.sys_to,
                    clone_copy: version.clone_copy,
                });
        let results = engine
            .install_versions(install)
            .map_err(|error| self.response_error(task, crate::Error::from(error)))?;

        let mut accepted = 0;
        let mut stored_rows = Vec::new();
        let mut accepted_geometry = Vec::new();
        let mut search_rows = Vec::new();
        for (row_idx, (((mut values, version), result), geometry)) in rows
            .into_iter()
            .zip(restored_versions)
            .zip(results)
            .zip(geometry_rows)
            .enumerate()
        {
            let Some(sys_from) = result.wal_records.iter().find_map(|record| match record {
                nodedb_columnar::wal_record::ColumnarWalRecord::InsertRow { sys_from, .. } => {
                    Some(*sys_from)
                }
                _ => None,
            }) else {
                continue;
            };
            accepted += 1;
            if collect_search
                && version.sys_to.is_none()
                && let Some(surrogate) = surrogates.get(row_idx).copied()
            {
                let search_values = if collect_stored_rows {
                    values.clone()
                } else {
                    std::mem::take(&mut values)
                };
                search_rows.push(ColumnarSearchRow {
                    surrogate,
                    values: search_values,
                    sys_from,
                });
            }
            if collect_stored_rows {
                stored_rows.push(values);
            }
            if let Some(geometry) = geometry {
                accepted_geometry.push((geometry, sys_from, version.sys_to));
            }
        }

        Ok(RowIngestOutcome {
            accepted,
            stored_rows,
            event_rows: Vec::new(),
            geometry_rows: accepted_geometry,
            search_rows,
            insert_undo,
        })
    }
}

/// The cells of `obj` in schema column order, each coerced to its column.
///
/// The temporal columns pass `temporal` first ([`IngestTemporal::row_bounds`]):
/// a value that is not a time, an empty interval and a client `_ts_system`
/// refuse the row. On a bitemporal collection `_ts_system` takes `0` until
/// the caller stamps it, and absent valid bounds take the open interval
/// `[i64::MIN, i64::MAX)`.
pub(in crate::data::executor) fn schema_row_values(
    schema: &ColumnarSchema,
    temporal: &IngestTemporal<'_>,
    obj: &HashMap<String, Value>,
) -> crate::Result<Vec<Value>> {
    let bounds = temporal.row_bounds(
        obj.iter()
            .map(|(name, value)| (name.as_str(), value_time(value))),
    )?;
    let bitemporal = temporal.bitemporal;
    schema
        .columns
        .iter()
        .map(|col| match col.name.as_str() {
            TS_SYSTEM if bitemporal => Ok(Value::Integer(0)),
            TS_VALID_FROM if bitemporal => Ok(Value::Integer(bounds.valid_from_or_min())),
            TS_VALID_UNTIL if bitemporal => Ok(Value::Integer(bounds.until_or_max())),
            _ => ndb_field_to_value(obj.get(&col.name), col),
        })
        .collect()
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
