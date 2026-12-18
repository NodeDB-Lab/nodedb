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
mod tests {
    use super::*;
    use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
    use nodedb_types::columnar::{ColumnDef, ColumnType};
    use nodedb_types::{DatabaseId, Surrogate};

    fn schema() -> ColumnarSchema {
        ColumnarSchema {
            columns: vec![
                ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
                ColumnDef::required("v", ColumnType::Int64),
            ],
            version: 1,
        }
    }

    #[test]
    fn an_update_of_a_flushed_row_keeps_the_surrogate_its_segment_records() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let key: ColumnarEngineKey = (
            DatabaseId::DEFAULT,
            crate::types::TenantId::new(1),
            "m".to_string(),
        );
        let mut engine = nodedb_columnar::MutationEngine::new("m".to_string(), schema());
        engine
            .insert_with_surrogate(
                &[Value::Integer(1), Value::Integer(10)],
                Surrogate::new(42),
                1,
            )
            .expect("insert");
        let segment_id = engine.next_segment_id();
        let sidecar = engine.memtable_surrogates().to_vec();
        let _drained = engine.memtable_mut().drain_optimized();
        engine.on_memtable_flushed(segment_id).expect("flush");
        core.columnar_engines.insert(key.clone(), engine);
        core.columnar_flushed_surrogates
            .insert(key.clone(), vec![sidecar]);

        let outcome = core
            .apply_columnar_update_rows(
                &make_default_task(),
                &key,
                &schema(),
                &[(
                    Value::Integer(1),
                    vec![Value::Integer(1), Value::Integer(99)],
                )],
                None,
                None,
            )
            .expect("apply");

        assert_eq!(outcome.affected, 1);
        let live: Vec<(Option<Surrogate>, Vec<Value>)> = core
            .columnar_engines
            .get(&key)
            .expect("engine")
            .scan_memtable_rows_with_surrogates()
            .collect::<Result<_, _>>()
            .expect("read");
        assert_eq!(
            live,
            vec![(
                Some(Surrogate::new(42)),
                vec![Value::Integer(1), Value::Integer(99)]
            )]
        );
    }

    fn two_row_key(core: &mut CoreLoop) -> ColumnarEngineKey {
        let key: ColumnarEngineKey = (
            DatabaseId::DEFAULT,
            crate::types::TenantId::new(1),
            "m".to_string(),
        );
        let mut engine = nodedb_columnar::MutationEngine::new("m".to_string(), schema());
        engine
            .insert(&[Value::Integer(1), Value::Integer(10)], 1)
            .expect("insert");
        engine
            .insert(&[Value::Integer(2), Value::Integer(20)], 1)
            .expect("insert");
        core.columnar_engines.insert(key.clone(), engine);
        key
    }

    fn live_rows(core: &CoreLoop, key: &ColumnarEngineKey) -> Vec<Vec<Value>> {
        core.columnar_engines
            .get(key)
            .expect("engine")
            .scan_memtable_rows()
            .collect::<Result<_, _>>()
            .expect("read")
    }

    fn bound_row(core: &CoreLoop, key: &ColumnarEngineKey, pk: i64) -> Option<RowLocation> {
        core.columnar_engines
            .get(key)
            .expect("engine")
            .pk_index()
            .get(&encode_pk(&Value::Integer(pk)))
            .copied()
    }

    #[test]
    fn an_update_refused_partway_reverses_the_rows_it_already_changed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let key = two_row_key(&mut core);

        // Row 2's post-image breaks NOT NULL, after row 1 is already updated.
        let result = core.apply_columnar_update_rows(
            &make_default_task(),
            &key,
            &schema(),
            &[
                (
                    Value::Integer(1),
                    vec![Value::Integer(1), Value::Integer(11)],
                ),
                (Value::Integer(2), vec![Value::Integer(2), Value::Null]),
            ],
            None,
            None,
        );

        match result {
            Err(crate::Error::RejectedConstraint { .. }) => {}
            Err(other) => panic!("expected the NOT NULL refusal, got {other:?}"),
            Ok(outcome) => panic!("expected a refusal, {} rows applied", outcome.affected),
        }
        assert_eq!(
            live_rows(&core, &key),
            vec![
                vec![Value::Integer(1), Value::Integer(10)],
                vec![Value::Integer(2), Value::Integer(20)],
            ]
        );
        assert_eq!(
            core.columnar_engines
                .get(&key)
                .expect("engine")
                .memtable()
                .row_count(),
            2
        );
        assert_eq!(bound_row(&core, &key, 1).map(|loc| loc.row_index), Some(0));
    }

    #[test]
    fn a_delete_refused_partway_restores_the_rows_it_already_removed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let key = two_row_key(&mut core);

        // PK 99 is unbound, after row 1 is already removed.
        let result = core.apply_columnar_delete_pks(
            &key,
            &schema(),
            &[Value::Integer(1), Value::Integer(99)],
            ColumnarDeleteMode::Close { system_from: None },
            None,
        );

        match result {
            Err(crate::Error::Storage { .. }) => {}
            Err(other) => panic!("expected the unbound-key refusal, got {other:?}"),
            Ok(outcome) => panic!("expected a refusal, {} rows applied", outcome.affected),
        }
        assert_eq!(
            live_rows(&core, &key),
            vec![
                vec![Value::Integer(1), Value::Integer(10)],
                vec![Value::Integer(2), Value::Integer(20)],
            ]
        );
        assert_eq!(bound_row(&core, &key, 1).map(|loc| loc.row_index), Some(0));
    }

    #[test]
    fn pk_shift_id_plus_one_preserves_every_row_and_surrogate() {
        use crate::bridge::envelope::Status;
        use crate::data::executor::handlers::columnar_mutation::ColumnarDml;
        use nodedb_physical::physical_plan::UpdateValue;
        use nodedb_query::expr::{BinaryOp, SqlExpr};
        use nodedb_types::RlsWriteCheck;

        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let key: ColumnarEngineKey = (
            DatabaseId::DEFAULT,
            crate::types::TenantId::new(1),
            "m".to_string(),
        );
        let mut engine = nodedb_columnar::MutationEngine::new("m".to_string(), schema());
        for (id, v, sur) in [(1, 10, 101), (2, 20, 102), (3, 30, 103)] {
            engine
                .insert_with_surrogate(
                    &[Value::Integer(id), Value::Integer(v)],
                    Surrogate::new(sur),
                    1,
                )
                .expect("insert");
        }
        core.columnar_engines.insert(key.clone(), engine);

        let updates = vec![(
            "id".to_string(),
            UpdateValue::Expr(SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column("id".to_string())),
                op: BinaryOp::Add,
                right: Box::new(SqlExpr::Literal(Value::Integer(1))),
            }),
        )];
        let resp = core.execute_columnar_update(
            &make_default_task(),
            ColumnarDml {
                collection: "m",
                filter_bytes: &[],
                system_from: None,
                rls_write_check: &RlsWriteCheck::NoPolicyApplies,
                returning: None,
                rls_filters: &[],
            },
            &updates,
            None,
        );
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);

        let mut rows: Vec<(Option<Surrogate>, i64, i64)> = core
            .columnar_engines
            .get(&key)
            .expect("engine")
            .scan_memtable_rows_with_surrogates()
            .map(|r| {
                let (sur, vals) = r.expect("read");
                let (Value::Integer(id), Value::Integer(v)) = (&vals[0], &vals[1]) else {
                    panic!("unexpected row: {vals:?}");
                };
                (sur, *id, *v)
            })
            .collect();
        rows.sort_by_key(|r| r.1);
        assert_eq!(
            rows,
            vec![
                (Some(Surrogate::new(101)), 2, 10),
                (Some(Surrogate::new(102)), 3, 20),
                (Some(Surrogate::new(103)), 4, 30),
            ]
        );
        assert!(bound_row(&core, &key, 1).is_none());
        assert!(bound_row(&core, &key, 4).is_some());
    }

    #[test]
    fn pk_swap_a_and_b_preserves_both_rows_and_bitemporal_history() {
        use crate::bridge::envelope::Status;
        use crate::data::executor::handlers::columnar_mutation::ColumnarDml;
        use nodedb_physical::physical_plan::UpdateValue;
        use nodedb_query::expr::SqlExpr;
        use nodedb_types::RlsWriteCheck;
        use nodedb_types::columnar::schema::{TS_SYSTEM, TS_VALID_FROM, TS_VALID_UNTIL};

        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let key: ColumnarEngineKey = (
            DatabaseId::DEFAULT,
            crate::types::TenantId::new(1),
            "m".to_string(),
        );
        let mut engine = nodedb_columnar::MutationEngine::new("m".to_string(), schema());
        engine
            .insert_with_surrogate(
                &[Value::Integer(1), Value::Integer(10)],
                Surrogate::new(11),
                1,
            )
            .expect("insert 1");
        engine
            .insert_with_surrogate(
                &[Value::Integer(2), Value::Integer(20)],
                Surrogate::new(22),
                1,
            )
            .expect("insert 2");
        core.columnar_engines.insert(key.clone(), engine);

        let updates = vec![(
            "id".to_string(),
            UpdateValue::Expr(SqlExpr::Case {
                operand: Some(Box::new(SqlExpr::Column("id".to_string()))),
                when_thens: vec![(
                    SqlExpr::Literal(Value::Integer(1)),
                    SqlExpr::Literal(Value::Integer(2)),
                )],
                else_expr: Some(Box::new(SqlExpr::Literal(Value::Integer(1)))),
            }),
        )];
        let resp = core.execute_columnar_update(
            &make_default_task(),
            ColumnarDml {
                collection: "m",
                filter_bytes: &[],
                system_from: None,
                rls_write_check: &RlsWriteCheck::NoPolicyApplies,
                returning: None,
                rls_filters: &[],
            },
            &updates,
            None,
        );
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);

        let mut rows: Vec<(Option<Surrogate>, i64, i64)> = core
            .columnar_engines
            .get(&key)
            .expect("engine")
            .scan_memtable_rows_with_surrogates()
            .map(|r| {
                let (sur, vals) = r.expect("read");
                let (Value::Integer(id), Value::Integer(v)) = (&vals[0], &vals[1]) else {
                    panic!("unexpected row: {vals:?}");
                };
                (sur, *id, *v)
            })
            .collect();
        rows.sort_by_key(|r| r.1);
        assert_eq!(
            rows,
            vec![
                (Some(Surrogate::new(22)), 1, 20),
                (Some(Surrogate::new(11)), 2, 10),
            ]
        );

        // Bitemporal reverse-order swap (2 -> 1 before 1 -> 2) preserves valid history and restore.
        let bt_key: ColumnarEngineKey = (
            DatabaseId::DEFAULT,
            crate::types::TenantId::new(1),
            "bt".to_string(),
        );
        let bt_schema = ColumnarSchema::new(vec![
            ColumnDef::required(TS_SYSTEM, ColumnType::Int64),
            ColumnDef::required(TS_VALID_FROM, ColumnType::Int64),
            ColumnDef::required(TS_VALID_UNTIL, ColumnType::Int64),
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::required("v", ColumnType::Int64),
        ])
        .expect("bt schema");
        let mut bt_engine =
            nodedb_columnar::MutationEngine::new("bt".to_string(), bt_schema.clone());
        bt_engine
            .insert(
                &[
                    Value::Integer(100),
                    Value::Integer(0),
                    Value::Integer(i64::MAX),
                    Value::Integer(1),
                    Value::Integer(10),
                ],
                0,
            )
            .expect("insert 1");
        bt_engine
            .insert(
                &[
                    Value::Integer(200),
                    Value::Integer(0),
                    Value::Integer(i64::MAX),
                    Value::Integer(2),
                    Value::Integer(20),
                ],
                0,
            )
            .expect("insert 2");
        core.columnar_engines.insert(bt_key.clone(), bt_engine);

        core.apply_columnar_update_rows(
            &make_default_task(),
            &bt_key,
            &bt_schema,
            &[
                (
                    Value::Integer(2),
                    vec![
                        Value::Integer(200),
                        Value::Integer(0),
                        Value::Integer(i64::MAX),
                        Value::Integer(1),
                        Value::Integer(20),
                    ],
                ),
                (
                    Value::Integer(1),
                    vec![
                        Value::Integer(100),
                        Value::Integer(0),
                        Value::Integer(i64::MAX),
                        Value::Integer(2),
                        Value::Integer(10),
                    ],
                ),
            ],
            Some(300),
            None,
        )
        .expect("bitemporal swap");

        let bt_eng = core.columnar_engines.get(&bt_key).expect("bt engine");
        let at_250: Vec<(i64, i64)> = bt_eng
            .scan_memtable_versions(nodedb_columnar::VersionCut::At(250))
            .map(|r| {
                let vals = r.expect("read").2;
                (vals[3].as_i64().unwrap(), vals[4].as_i64().unwrap())
            })
            .collect();
        assert_eq!(at_250, vec![(1, 10), (2, 20)]);

        let stored = bt_eng.stored_versions(&[], &[], None).expect("stored");
        let mut restored = nodedb_columnar::MutationEngine::new("bt".to_string(), bt_schema);
        restored
            .install_versions(stored.iter().map(|v| nodedb_columnar::InstallRow {
                values: &v.values,
                surrogate: v.surrogate,
                sys_from: v.sys_from,
                sys_to: v.sys_to,
                clone_copy: false,
            }))
            .expect("restore bitemporal swap");
        let restored_live: Vec<(i64, i64)> = restored
            .scan_memtable_rows()
            .map(|r| {
                let vals = r.expect("read");
                (vals[3].as_i64().unwrap(), vals[4].as_i64().unwrap())
            })
            .collect();
        assert_eq!(restored_live, vec![(1, 20), (2, 10)]);
    }

    #[test]
    fn duplicate_target_pk_is_rejected_with_23505_without_mutating() {
        use crate::bridge::envelope::ErrorCode;
        use crate::data::executor::handlers::columnar_mutation::ColumnarDml;
        use nodedb_physical::physical_plan::UpdateValue;
        use nodedb_types::RlsWriteCheck;

        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let key = two_row_key(&mut core);

        let resp = core.execute_columnar_update(
            &make_default_task(),
            ColumnarDml {
                collection: "m",
                filter_bytes: &[],
                system_from: None,
                rls_write_check: &RlsWriteCheck::NoPolicyApplies,
                returning: None,
                rls_filters: &[],
            },
            &[(
                "id".to_string(),
                UpdateValue::Literal(
                    nodedb_types::value_to_msgpack(&Value::Integer(1)).expect("lit"),
                ),
            )],
            None,
        );
        assert!(
            matches!(
                resp.error_code.as_deref(),
                Some(ErrorCode::RejectedConstraint { constraint, .. }) if constraint == "unique"
            ),
            "expected 23505 unique constraint rejection, got {:?}",
            resp.error_code
        );
        assert_eq!(
            live_rows(&core, &key),
            vec![
                vec![Value::Integer(1), Value::Integer(10)],
                vec![Value::Integer(2), Value::Integer(20)],
            ]
        );
    }
}
