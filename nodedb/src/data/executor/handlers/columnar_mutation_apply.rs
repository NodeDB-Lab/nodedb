// SPDX-License-Identifier: BUSL-1.1

//! Per-row apply for a columnar UPDATE / DELETE once the row set is known:
//! the `MutationEngine` mutation, its undo capture, and the R-tree cascade
//! that keeps spatial predicates from finding rows the collection no
//! longer holds.
//!
//! Shared by the predicate handlers (`columnar_mutation.rs`) and the
//! resolved-row-set handlers (`columnar_resolved_mutation.rs`), so the two
//! cannot drift in what a mutation leaves behind. The close of a bitemporal
//! key lives in `columnar_close_apply.rs`.

use nodedb_columnar::pk_index::{RowLocation, encode_pk};
use nodedb_types::columnar::ColumnarSchema;
use nodedb_types::{Surrogate, Value};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_resolve::{
    UpdatePkCheckRow, check_update_post_image_pk_uniqueness,
};
use crate::data::executor::handlers::columnar_write::{
    ColumnarSearchTarget, GeometryIndexDelta, RemovedColumnarRow, RemovedSpatialEntry,
    engine_location_surrogate, row_values_to_object, schema_has_geometry, wal_insert_sys_from,
};
use crate::data::executor::handlers::transaction::undo::UndoEntry;
use crate::data::executor::handlers::transaction::undo::memory::abort_error;
use crate::data::executor::task::ExecutionTask;

/// Engine map key of one columnar collection.
pub(in crate::data::executor) type ColumnarEngineKey =
    (nodedb_types::DatabaseId, crate::types::TenantId, String);

/// What [`CoreLoop::apply_columnar_update_rows`] changed, for the caller's
/// `UndoEntry::ColumnarUpdate`.
pub(in crate::data::executor) struct ColumnarUpdateOutcome {
    pub affected: u64,
    pub inserted_pks: Vec<Vec<u8>>,
    pub displaced: Vec<(Vec<u8>, RowLocation)>,
    pub restored: Vec<(Vec<u8>, RowLocation)>,
    /// Post-update row images in apply order, with any `_ts_system` stamp
    /// already installed.
    pub post_images: Vec<Vec<Value>>,
    /// Pre-update row images captured when an Event Plane consumer reads the
    /// collection. Empty otherwise.
    pub pre_images: Vec<Option<Vec<Value>>>,
    /// Fallback surrogates for event `RowId`s when a schema has no PK.
    pub event_surrogates: Vec<Option<nodedb_types::Surrogate>>,
}

/// How [`CoreLoop::apply_columnar_delete_pks`] removes a key.
#[derive(Clone, Copy)]
pub(in crate::data::executor) enum ColumnarDeleteMode {
    /// A bitemporal collection closes each key with a tombstone version
    /// stamped as an UPDATE stamps: the Calvin transaction's ordinal, else
    /// `system_from`, else a fresh one, raised above the key's newest stored
    /// version. The closed version stays as history. Any other collection
    /// ends the bound row at that ordinal, raised above its `sys_from`.
    Close { system_from: Option<i64> },
    /// End the bound row in every collection, at the Calvin transaction's
    /// ordinal, else `system_from`, else a fresh one. The ended row stays as
    /// history. A transaction's row-image install removes the base rows it
    /// displaced this way.
    Erase { system_from: Option<i64> },
}

/// What [`CoreLoop::apply_columnar_delete_pks`] changed, for the caller's
/// undo entry ([`Self::undo_entry`]).
pub(in crate::data::executor) struct ColumnarDeleteOutcome {
    pub affected: u64,
    /// Each removed key and the row it was bound to.
    pub restored: Vec<(Vec<u8>, RowLocation)>,
    /// The memtable row count before the first tombstone version was
    /// appended. `None` when no key was closed: every row was marked deleted.
    pub closed_from: Option<usize>,
}

impl ColumnarDeleteOutcome {
    /// The undo entry that reverses this outcome: a close cuts its
    /// tombstones and re-binds each key, a delete clears each mark and
    /// re-binds each key.
    pub(in crate::data::executor) fn undo_entry(
        self,
        collection_key: ColumnarEngineKey,
    ) -> UndoEntry {
        match self.closed_from {
            Some(row_count_before) => UndoEntry::ColumnarUpdate {
                collection_key,
                row_count_before,
                inserted_pks: Vec::new(),
                displaced: Vec::new(),
                restored: self.restored,
            },
            None => UndoEntry::ColumnarDelete {
                collection_key,
                restored: self.restored,
            },
        }
    }
}

/// The surrogate the segment sidecar records for the flushed row at `loc`.
/// Segment ids are 1-based: segment `n` is sidecar index `n - 1`.
pub(in crate::data::executor) fn flushed_row_surrogate(
    sidecars: &std::collections::HashMap<
        ColumnarEngineKey,
        nodedb_columnar::mutation::snapshot::FlushedSurrogateTable,
    >,
    key: &ColumnarEngineKey,
    loc: RowLocation,
) -> Option<nodedb_types::Surrogate> {
    let segment_index = usize::try_from(loc.segment_id.checked_sub(1)?).ok()?;
    sidecars
        .get(key)?
        .get(segment_index)?
        .get(loc.row_index as usize)
        .copied()
        .flatten()
}

impl CoreLoop {
    /// Apply `(old_pk, post_image)` rows all-or-nothing, updating search and R-tree indexes.
    pub(in crate::data::executor) fn apply_columnar_update_rows(
        &mut self,
        task: &ExecutionTask,
        key: &ColumnarEngineKey,
        schema: &ColumnarSchema,
        rows: &[(Value, Vec<Value>)],
        system_from: Option<i64>,
        undo_log: Option<&mut Vec<UndoEntry>>,
    ) -> crate::Result<ColumnarUpdateOutcome> {
        let stamp = self.columnar_system_ordinal(system_from, 0);
        let stamped;
        let rows = if schema.is_bitemporal() {
            let mut owned = rows.to_vec();
            self.stamp_columnar_update_rows(key, schema, &mut owned, system_from)?;
            self.unify_bitemporal_pk_change_stamps(key, schema, &mut owned)?;
            stamped = owned;
            stamped.as_slice()
        } else {
            rows
        };
        let closings = if schema.is_bitemporal() {
            self.columnar_update_closings(key, schema, rows)?
        } else {
            vec![None; rows.len()]
        };
        let has_geometry = schema_has_geometry(schema);
        let collection = key.2.as_str();
        let emit_events = self.columnar_emits_events(task, collection);
        let row_count_before = self
            .columnar_engines
            .get(key)
            .map(|engine| engine.memtable().row_count())
            .ok_or_else(|| engine_missing(collection))?;
        let pre_images = self.read_geometry_pre_images(
            key,
            has_geometry || emit_events,
            rows.iter().map(|r| &r.0),
        )?;
        if has_geometry {
            let post: Vec<_> = rows
                .iter()
                .map(|(_, r)| row_values_to_object(schema, r))
                .collect();
            self.check_columnar_geometry_srids(task, schema, collection, &post)?;
        }
        for (_, new_row) in rows {
            crate::data::executor::row_image_native::check_columnar_row(
                collection, schema, new_row,
            )?;
        }
        let prepared = self.prepare_columnar_updates(key, schema, rows)?;
        let mut state = UpdateRollback::new(row_count_before);
        let plan = UpdateBatch {
            rows,
            prepared: &prepared,
            closings: &closings,
            pre_images: &pre_images,
            stamp,
        };
        if let Err(error) = self.apply_columnar_update_phases(task, key, schema, plan, &mut state) {
            return Err(self.rollback_columnar_update(key, state, error));
        }
        if let Some(log) = undo_log {
            log.extend(state.undo);
            push_removed_spatial_undo(log, state.spatial_removed);
            Self::push_geometry_index_undo(log, state.geometry_delta);
        }
        state.outcome.post_images = rows.iter().map(|(_, new_row)| new_row.clone()).collect();
        if emit_events {
            state.outcome.pre_images = pre_images;
            state.outcome.event_surrogates = prepared.iter().map(|p| p.old_surrogate).collect();
        }
        Ok(state.outcome)
    }

    /// Emit `WriteOp::Update` events for every `(pre_image, post_image)` pair
    /// captured by [`Self::apply_columnar_update_rows`].
    pub(in crate::data::executor) fn emit_columnar_update_events(
        &mut self,
        task: &ExecutionTask,
        collection: &str,
        schema: &ColumnarSchema,
        pre_images: &[Option<Vec<Value>>],
        post_images: &[Vec<Value>],
        surrogates: &[Option<Surrogate>],
    ) {
        for ((pre_image, new_row), surrogate) in pre_images.iter().zip(post_images).zip(surrogates)
        {
            let row_id = crate::data::executor::handlers::columnar_write::columnar_row_id(
                schema, new_row, *surrogate,
            );
            self.emit_columnar_row_event(
                task,
                collection,
                schema,
                crate::event::WriteOp::Update,
                row_id,
                Some(new_row),
                pre_image.as_deref(),
            );
        }
    }

    fn apply_columnar_update_phases(
        &mut self,
        task: &ExecutionTask,
        key: &ColumnarEngineKey,
        schema: &ColumnarSchema,
        plan: UpdateBatch<'_>,
        state: &mut UpdateRollback,
    ) -> crate::Result<()> {
        let collection = key.2.as_str();
        let has_geometry = schema_has_geometry(schema);
        let needs_search =
            self.columnar_needs_search_index(key.0.as_u64(), key.1.as_u64(), collection, schema);

        // Phase 1: delete/close PK-changing old keys before inserting post-images so
        // shifting or swapping PKs never tombstones another matched row.
        for ((old_pk, _), (prep, closing)) in plan
            .rows
            .iter()
            .zip(plan.prepared.iter().zip(plan.closings))
        {
            if !prep.pk_changed {
                continue;
            }
            let eng = self
                .columnar_engines
                .get_mut(key)
                .ok_or_else(|| engine_missing(collection))?;
            match closing {
                Some(tombstone) => eng.close(tombstone, prep.flushed_surrogate, plan.stamp)?,
                None => eng.delete(old_pk, plan.stamp)?,
            };
            state
                .outcome
                .restored
                .push((prep.old_pk_bytes.clone(), prep.old_location));
        }

        // Phase 2: update same-PK rows in place and insert PK-changing post-images.
        let mut new_sys_froms = Vec::with_capacity(plan.rows.len());
        for ((old_pk, new_row), prep) in plan.rows.iter().zip(plan.prepared) {
            let eng = self
                .columnar_engines
                .get_mut(key)
                .ok_or_else(|| engine_missing(collection))?;
            let res = if prep.pk_changed {
                match prep.old_surrogate {
                    Some(s) => eng.insert_with_surrogate(new_row, s, plan.stamp)?,
                    None => eng.insert(new_row, plan.stamp)?,
                }
            } else {
                state
                    .outcome
                    .restored
                    .push((prep.old_pk_bytes.clone(), prep.old_location));
                eng.update(old_pk, new_row, prep.flushed_surrogate, plan.stamp)?
            };
            state.outcome.inserted_pks.push(prep.new_pk_bytes.clone());
            state.outcome.affected += 1;
            new_sys_froms.push(wal_insert_sys_from(&res.wal_records, plan.stamp));
        }

        // Phase 3: update search and R-tree indexes after all engine writes settle.
        if needs_search {
            let target = ColumnarSearchTarget {
                database_id: key.0.as_u64(),
                tid: key.1.as_u64(),
                collection,
                schema,
            };
            for (((_, new_row), prep), &sys_from) in
                plan.rows.iter().zip(plan.prepared).zip(&new_sys_froms)
            {
                self.apply_columnar_update_search(
                    target,
                    prep.old_surrogate,
                    None,
                    new_row,
                    sys_from,
                    Some(&mut state.undo),
                )?;
            }
        }
        if has_geometry {
            for (pre_image, prep) in plan.pre_images.iter().zip(plan.prepared) {
                if let Some(row) = pre_image {
                    let removed = RemovedColumnarRow {
                        row,
                        sys_to: self.columnar_row_end(key, Some(prep.old_location)),
                    };
                    state
                        .spatial_removed
                        .extend(self.remove_columnar_row_spatial_entries(
                            key.0, key.1, collection, schema, removed,
                        ));
                }
            }
            for (_, new_row) in plan.rows {
                let delta = self.index_columnar_geometry_columns(
                    task,
                    schema,
                    collection,
                    &[row_values_to_object(schema, new_row)],
                )?;
                state.geometry_delta.removed.extend(delta.removed);
                state.geometry_delta.inserted.extend(delta.inserted);
            }
        }
        Ok(())
    }

    /// Pre-images for `pks` when `has_geometry` is true, or `None` placeholders otherwise.
    pub(super) fn read_geometry_pre_images<'v>(
        &self,
        key: &ColumnarEngineKey,
        has_geometry: bool,
        pks: impl Iterator<Item = &'v Value>,
    ) -> crate::Result<Vec<Option<Vec<Value>>>> {
        pks.map(|pk| {
            if has_geometry {
                self.read_columnar_row_by_pk(key, &encode_pk(pk))
            } else {
                Ok(None)
            }
        })
        .collect()
    }

    /// Unify `_ts_system` across all rows in a PK-changing bitemporal batch so
    /// closing tombstones precede replacement versions at the same ordinal.
    fn unify_bitemporal_pk_change_stamps(
        &self,
        key: &ColumnarEngineKey,
        schema: &ColumnarSchema,
        rows: &mut [(Value, Vec<Value>)],
    ) -> crate::Result<()> {
        let Some(ts_idx) = schema.ts_system_idx() else {
            return Ok(());
        };
        let Some(engine) = self.columnar_engines.get(key) else {
            return Ok(());
        };
        let mut any_pk_change = false;
        for (old_pk, new_row) in rows.iter() {
            if encode_pk(old_pk) != engine.encode_pk_from_row(new_row)? {
                any_pk_change = true;
                break;
            }
        }
        let Some(max_stamp) = any_pk_change
            .then(|| {
                rows.iter()
                    .filter_map(|(_, r)| r.get(ts_idx).and_then(Value::as_i64))
                    .max()
            })
            .flatten()
        else {
            return Ok(());
        };
        for (_, row) in rows.iter_mut() {
            if let Some(cell) = row.get_mut(ts_idx) {
                *cell = Value::Integer(max_stamp);
            }
        }
        Ok(())
    }

    fn prepare_columnar_updates(
        &self,
        key: &ColumnarEngineKey,
        schema: &ColumnarSchema,
        rows: &[(Value, Vec<Value>)],
    ) -> crate::Result<Vec<PreparedColumnarUpdate>> {
        let collection = key.2.as_str();
        let eng = self
            .columnar_engines
            .get(key)
            .ok_or_else(|| engine_missing(collection))?;
        let mut prepared = Vec::with_capacity(rows.len());
        for (old_pk, new_row) in rows {
            let old_pk_bytes = encode_pk(old_pk);
            let old_location = eng
                .pk_index()
                .get(&old_pk_bytes)
                .copied()
                .ok_or(nodedb_columnar::ColumnarError::PrimaryKeyNotFound)?;
            let new_pk_bytes = eng.encode_pk_from_row(new_row)?;
            let old_surrogate = engine_location_surrogate(
                eng,
                &self.columnar_flushed_surrogates,
                key,
                old_location,
            );
            let flushed_surrogate = (old_location.segment_id != eng.memtable_segment_id())
                .then_some(old_surrogate)
                .flatten();
            prepared.push(PreparedColumnarUpdate {
                pk_changed: new_pk_bytes != old_pk_bytes,
                old_pk_bytes,
                new_pk_bytes,
                old_location,
                old_surrogate,
                flushed_surrogate,
            });
        }
        if !prepared.is_empty() {
            let checks: Vec<_> = prepared
                .iter()
                .zip(rows)
                .map(|(p, (_, new_row))| UpdatePkCheckRow {
                    old_pk_bytes: &p.old_pk_bytes,
                    new_pk_bytes: &p.new_pk_bytes,
                    new_row,
                })
                .collect();
            check_update_post_image_pk_uniqueness(eng, schema, collection, &checks)?;
        }
        Ok(prepared)
    }

    fn rollback_columnar_update(
        &mut self,
        key: &ColumnarEngineKey,
        state: UpdateRollback,
        error: crate::Error,
    ) -> crate::Error {
        let mut undo = state.undo;
        push_removed_spatial_undo(&mut undo, state.spatial_removed);
        Self::push_geometry_index_undo(&mut undo, state.geometry_delta);
        undo.push(UndoEntry::ColumnarUpdate {
            collection_key: key.clone(),
            row_count_before: state.row_count_before,
            inserted_pks: state.outcome.inserted_pks,
            displaced: state.outcome.displaced,
            restored: state.outcome.restored,
        });
        self.reverse_columnar_statement(key, undo, error)
    }

    /// Reverse in-memory `undo` entries for a failed statement, returning `error` or
    /// `RollbackFailed` if reversal fails.
    pub(super) fn reverse_columnar_statement(
        &mut self,
        key: &ColumnarEngineKey,
        undo: Vec<UndoEntry>,
        error: crate::Error,
    ) -> crate::Error {
        let reversal = self.undo_memory_effects(key.0.as_u64(), key.1.as_u64(), undo);
        abort_error(error, reversal)
    }
}

struct UpdateBatch<'a> {
    rows: &'a [(Value, Vec<Value>)],
    prepared: &'a [PreparedColumnarUpdate],
    closings: &'a [Option<Vec<Value>>],
    pre_images: &'a [Option<Vec<Value>>],
    stamp: i64,
}

struct PreparedColumnarUpdate {
    old_pk_bytes: Vec<u8>,
    new_pk_bytes: Vec<u8>,
    old_location: RowLocation,
    old_surrogate: Option<Surrogate>,
    flushed_surrogate: Option<Surrogate>,
    pk_changed: bool,
}

struct UpdateRollback {
    row_count_before: usize,
    outcome: ColumnarUpdateOutcome,
    undo: Vec<UndoEntry>,
    spatial_removed: Vec<RemovedSpatialEntry>,
    geometry_delta: GeometryIndexDelta,
}

impl UpdateRollback {
    fn new(row_count_before: usize) -> Self {
        Self {
            row_count_before,
            outcome: ColumnarUpdateOutcome {
                affected: 0,
                inserted_pks: Vec::new(),
                displaced: Vec::new(),
                restored: Vec::new(),
                post_images: Vec::new(),
                pre_images: Vec::new(),
                event_surrogates: Vec::new(),
            },
            undo: Vec::new(),
            spatial_removed: Vec::new(),
            geometry_delta: GeometryIndexDelta::default(),
        }
    }
}

/// The error for a columnar engine that is absent mid-statement.
pub(super) fn engine_missing(collection: &str) -> crate::Error {
    crate::Error::Internal {
        detail: format!("columnar engine not found for collection '{collection}'"),
    }
}

/// Record removed R-tree entries so a rollback re-inserts them. Shares
/// `CoreLoop::push_geometry_index_undo`'s removed-entry push with an empty
/// inserted half.
pub(super) fn push_removed_spatial_undo(
    undo_log: &mut Vec<UndoEntry>,
    removed: Vec<RemovedSpatialEntry>,
) {
    CoreLoop::push_geometry_index_undo(
        undo_log,
        GeometryIndexDelta {
            removed,
            inserted: Vec::new(),
        },
    );
}

#[cfg(test)]
#[path = "columnar_mutation_apply_tests.rs"]
mod tests;
