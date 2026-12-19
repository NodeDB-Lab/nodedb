// SPDX-License-Identifier: BUSL-1.1

//! Primary-key overlay resolution and collision-free slot allocation for
//! columnar transaction staging.
//!
//! Resolves conflicts in `BASE ∪ OVERLAY` by encoded primary key rather than
//! raw `u32` surrogate so PK-moving `UPDATE`s, post-update re-inserts reusing a
//! prior surrogate, and committed rows sharing a surrogate never collide or
//! hide each other in the staging overlay.

use std::collections::{HashMap, HashSet};

use nodedb_columnar::pk_index::encode_pk;
use nodedb_types::columnar::ColumnarSchema;
use nodedb_types::value::Value;
use nodedb_types::{DatabaseId, RowIdentity};

use super::stage_columnar_schema::columnar_row_identity;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_row_key::ColumnarKeyColumns;
use crate::data::executor::handlers::transaction::overlay::{Staged, decode_staged_row};
use crate::data::executor::task::ExecutionTask;
use crate::types::{TenantId, TxnId};

type CollKey = (DatabaseId, TenantId, String);

/// Target primary key and candidate surrogate for
/// [`CoreLoop::resolve_and_note_columnar_slot`].
pub(super) struct ColumnarSlotTarget<'a> {
    pub pk: &'a Value,
    pub pk_bytes: &'a [u8],
    pub candidate_surrogate: u32,
}

/// Shared statement-time target context for staging matched columnar DML rows.
#[derive(Clone, Copy)]
pub(super) struct StageColumnarWriteScope<'a> {
    pub task: &'a ExecutionTask,
    pub txn_id: TxnId,
    pub coll_key: &'a CollKey,
    pub schema: &'a ColumnarSchema,
}

/// Return the collection's primary-key columns when the schema declares a PK.
pub(super) fn columnar_pk_columns(schema: &ColumnarSchema) -> Option<ColumnarKeyColumns> {
    if schema.columns.iter().any(|c| c.primary_key) {
        ColumnarKeyColumns::require(schema, "staging").ok()
    } else {
        None
    }
}

/// Encode `row`'s primary key for `schema`, or `None` for keyless tables.
pub(super) fn encode_optional_row_pk(
    schema: &ColumnarSchema,
    row: &[Value],
    collection: &str,
) -> crate::Result<Option<Vec<u8>>> {
    let Some(cols) = columnar_pk_columns(schema) else {
        return Ok(None);
    };
    let pk = cols.key_of(row, collection)?;
    Ok(Some(encode_pk(&pk)))
}

/// Snapshot of a collection's columnar staging overlay indexed by encoded PK.
#[derive(Default)]
pub(super) struct ColumnarOverlayIndex {
    /// Current staged puts keyed by `encode_pk`, holding `(slot, decoded_row)`.
    pub(super) live_puts_by_pk: HashMap<Vec<u8>, (u32, Vec<Value>)>,
    /// Current staged put PKs keyed by overlay slot.
    pub(super) live_slot_pks: HashMap<u32, Vec<u8>>,
    /// Encoded base primary keys displaced or tombstoned in the overlay.
    pub(super) displaced_pks: HashSet<Vec<u8>>,
}

impl ColumnarOverlayIndex {
    /// Whether `pk_bytes` currently exists under `BASE ∪ OVERLAY`.
    pub(super) fn pk_exists(
        &self,
        core: &CoreLoop,
        txn_id: TxnId,
        coll_key: &CollKey,
        pk_bytes: &[u8],
    ) -> bool {
        if self.live_puts_by_pk.contains_key(pk_bytes) {
            return true;
        }
        if !core.stage_base_visible(txn_id, coll_key) || self.displaced_pks.contains(pk_bytes) {
            return false;
        }
        core.columnar_engines
            .get(coll_key)
            .is_some_and(|e| e.pk_index().contains(pk_bytes))
    }

    /// Read the current live row for `pk_bytes` under `BASE ∪ OVERLAY`.
    pub(super) fn prior_row(
        &self,
        core: &CoreLoop,
        txn_id: TxnId,
        coll_key: &CollKey,
        pk_bytes: &[u8],
    ) -> crate::Result<Option<Vec<Value>>> {
        if let Some((_, row)) = self.live_puts_by_pk.get(pk_bytes) {
            return Ok(Some(row.clone()));
        }
        if !core.stage_base_visible(txn_id, coll_key) || self.displaced_pks.contains(pk_bytes) {
            return Ok(None);
        }
        core.read_columnar_row_by_pk(coll_key, pk_bytes)
    }
}

impl CoreLoop {
    /// Build [`ColumnarOverlayIndex`] by scanning `txn_id`'s overlay entries for
    /// `coll_key`.
    pub(super) fn columnar_overlay_index(
        &self,
        txn_id: TxnId,
        coll_key: &CollKey,
        schema: &ColumnarSchema,
    ) -> crate::Result<ColumnarOverlayIndex> {
        let Some(overlay) = self.txn_overlays.get(&txn_id) else {
            return Ok(ColumnarOverlayIndex::default());
        };
        let key_cols = columnar_pk_columns(schema);
        let truncated = overlay.is_truncated(coll_key);
        let mut index = ColumnarOverlayIndex::default();
        for item in overlay.iter_for_collection(coll_key) {
            let (slot, staged) = item?;
            if !truncated
                && let Some(prior_msgpack) = overlay.base_pk(coll_key, slot)?
                && !prior_msgpack.is_empty()
            {
                let prior = nodedb_types::value_from_msgpack(&prior_msgpack).map_err(|e| {
                    crate::Error::Serialization {
                        format: "msgpack".into(),
                        detail: format!("columnar base key of '{}': {e}", coll_key.2),
                    }
                })?;
                index.displaced_pks.insert(encode_pk(&prior));
            }
            if let Staged::Put(body) = &*staged
                && let Some(values) = decode_staged_row(body)
                && let Some(ref cols) = key_cols
            {
                let pk = encode_pk(&cols.key_of(&values, &coll_key.2)?);
                index.live_slot_pks.insert(slot, pk.clone());
                index.live_puts_by_pk.insert(pk, (slot, values));
            }
        }
        Ok(index)
    }

    /// Resolve `(overlay_slot, optional_wal_surrogate)` for writing a columnar
    /// row with optional `pk_bytes` and `candidate_surrogate`. Reuses an
    /// existing overlay slot already holding `pk_bytes`; otherwise takes
    /// `candidate_surrogate` if non-zero and uncollided, or allocates a fresh
    /// synthetic slot while preserving `candidate_surrogate` for COMMIT WAL.
    pub(super) fn resolve_columnar_write_slot(
        &mut self,
        txn_id: TxnId,
        coll_key: &CollKey,
        overlay_idx: &ColumnarOverlayIndex,
        claimed: &mut HashSet<u32>,
        pk_bytes: Option<&[u8]>,
        candidate_surrogate: u32,
    ) -> crate::Result<(u32, Option<u32>)> {
        if let Some(pk) = pk_bytes
            && let Some(&(existing_slot, _)) = overlay_idx.live_puts_by_pk.get(pk)
        {
            claimed.insert(existing_slot);
            return Ok((existing_slot, None));
        }
        let occupied = candidate_surrogate == 0
            || claimed.contains(&candidate_surrogate)
            || self
                .txn_overlays
                .get(&txn_id)
                .map(|o| o.slot_occupied(coll_key, candidate_surrogate))
                .transpose()?
                .unwrap_or(false);
        if !occupied {
            claimed.insert(candidate_surrogate);
            return Ok((candidate_surrogate, None));
        }
        let slot = self.txn_overlay_mut(txn_id).allocate_slot(coll_key)?;
        claimed.insert(slot);
        let wal_surrogate = (candidate_surrogate != 0).then_some(candidate_surrogate);
        Ok((slot, wal_surrogate))
    }

    /// Stage a columnar post-image put onto `slot`, preserving `wal_surrogate`
    /// when `slot` was collision-remapped.
    pub(super) fn stage_columnar_put_resolved(
        &mut self,
        txn_id: TxnId,
        coll_key: &CollKey,
        slot: u32,
        wal_surrogate: Option<u32>,
        identity: &RowIdentity,
        body: Vec<u8>,
    ) -> crate::Result<()> {
        match wal_surrogate {
            Some(wal) => self.txn_overlay_mut(txn_id).insert_put_with_wal_surrogate(
                coll_key.clone(),
                slot,
                identity,
                body,
                wal,
            ),
            None => self.stage_bulk_put(txn_id, coll_key, slot, identity, body),
        }
    }

    /// Resolve a collision-free overlay slot for a columnar row and record its
    /// displaced base primary key before staging the put or tombstone.
    ///
    /// Reuses `candidate_surrogate` directly when it already holds a staged
    /// put for `target.pk_bytes`; otherwise allocates on `candidate_surrogate`
    /// if free or mints a synthetic slot so another slot that merely renamed a
    /// row into `target.pk_bytes` never hijacks a distinct base row.
    pub(super) fn resolve_and_note_columnar_slot(
        &mut self,
        txn_id: TxnId,
        coll_key: &CollKey,
        overlay_idx: &mut ColumnarOverlayIndex,
        claimed: &mut HashSet<u32>,
        target: ColumnarSlotTarget<'_>,
    ) -> crate::Result<(u32, Option<u32>)> {
        let same_overlay_row = target.candidate_surrogate != 0
            && overlay_idx
                .live_slot_pks
                .get(&target.candidate_surrogate)
                .is_some_and(|pk| pk.as_slice() == target.pk_bytes);
        let (slot, wal_surrogate) = if same_overlay_row {
            claimed.insert(target.candidate_surrogate);
            (target.candidate_surrogate, None)
        } else {
            self.resolve_columnar_write_slot(
                txn_id,
                coll_key,
                overlay_idx,
                claimed,
                None,
                target.candidate_surrogate,
            )?
        };
        self.stage_note_columnar_base_pk_into(
            txn_id,
            coll_key,
            slot,
            target.pk,
            &mut overlay_idx.displaced_pks,
        )?;
        Ok((slot, wal_surrogate))
    }

    /// Stage a columnar tombstone onto `slot`, preserving `wal_surrogate` when
    /// `slot` was collision-remapped.
    pub(super) fn stage_columnar_tombstone_resolved(
        &mut self,
        txn_id: TxnId,
        coll_key: &CollKey,
        slot: u32,
        wal_surrogate: Option<u32>,
        identity: &RowIdentity,
    ) -> crate::Result<()> {
        let overlay = self.txn_overlay_mut(txn_id);
        match wal_surrogate {
            Some(wal) => {
                overlay.insert_tombstone_with_wal_surrogate(coll_key.clone(), slot, identity, wal)
            }
            None => overlay.insert_tombstone(coll_key.clone(), slot, identity),
        }
    }

    /// Stage tombstones for matched columnar `DELETE` rows, returning any
    /// captured pre-images for `RETURNING`.
    pub(super) fn stage_columnar_delete_rows(
        &mut self,
        scope: StageColumnarWriteScope<'_>,
        affected_rows: Vec<(u32, Vec<Value>)>,
        keep_pre_images: bool,
    ) -> Result<(usize, Vec<Vec<Value>>), Response> {
        let collection = scope.coll_key.2.as_str();
        let key_columns = ColumnarKeyColumns::require(scope.schema, "DELETE")
            .map_err(|e| self.response_error(scope.task, e))?;
        let mut overlay_idx = self
            .columnar_overlay_index(scope.txn_id, scope.coll_key, scope.schema)
            .map_err(|e| self.response_error(scope.task, e))?;
        let mut claimed = HashSet::with_capacity(affected_rows.len());
        let mut pre_images: Vec<Vec<Value>> = if keep_pre_images {
            Vec::with_capacity(affected_rows.len())
        } else {
            Vec::new()
        };
        let affected = affected_rows.len();
        for (matched_surrogate, row) in affected_rows {
            let pk = key_columns
                .key_of(&row, collection)
                .map_err(|e| self.response_error(scope.task, e))?;
            let pk_bytes = encode_pk(&pk);
            let (slot, wal_surrogate) = self
                .resolve_and_note_columnar_slot(
                    scope.txn_id,
                    scope.coll_key,
                    &mut overlay_idx,
                    &mut claimed,
                    ColumnarSlotTarget {
                        pk: &pk,
                        pk_bytes: &pk_bytes,
                        candidate_surrogate: matched_surrogate,
                    },
                )
                .map_err(|e| self.response_error(scope.task, e))?;
            let identity = columnar_row_identity(scope.schema, &row, slot);
            self.stage_columnar_tombstone_resolved(
                scope.txn_id,
                scope.coll_key,
                slot,
                wal_surrogate,
                &identity,
            )
            .map_err(|e| self.response_error(scope.task, e))?;
            if keep_pre_images {
                pre_images.push(row);
            }
        }
        Ok((affected, pre_images))
    }

    /// Stage post-images for matched columnar `UPDATE` rows, returning any
    /// captured post-images for `RETURNING`.
    pub(super) fn stage_columnar_update_rows(
        &mut self,
        scope: StageColumnarWriteScope<'_>,
        base_rows: &[(u32, Vec<Value>)],
        new_rows: Vec<(u32, Vec<Value>)>,
        keep_post_images: bool,
    ) -> Result<(usize, Vec<Vec<Value>>), Response> {
        let collection = scope.coll_key.2.as_str();
        let key_columns = ColumnarKeyColumns::require(scope.schema, "UPDATE")
            .map_err(|e| self.response_error(scope.task, e))?;
        let mut overlay_idx = self
            .columnar_overlay_index(scope.txn_id, scope.coll_key, scope.schema)
            .map_err(|e| self.response_error(scope.task, e))?;
        let affected = new_rows.len();
        let mut claimed = HashSet::with_capacity(affected);
        let post_images: Vec<Vec<Value>> = if keep_post_images {
            new_rows.iter().map(|(_, r)| r.clone()).collect()
        } else {
            Vec::new()
        };
        for ((matched_surrogate, old_row), (_, new_row)) in base_rows.iter().zip(new_rows) {
            let old_pk = key_columns
                .key_of(old_row, collection)
                .map_err(|e| self.response_error(scope.task, e))?;
            let old_pk_bytes = encode_pk(&old_pk);
            let (slot, wal_surrogate) = self
                .resolve_and_note_columnar_slot(
                    scope.txn_id,
                    scope.coll_key,
                    &mut overlay_idx,
                    &mut claimed,
                    ColumnarSlotTarget {
                        pk: &old_pk,
                        pk_bytes: &old_pk_bytes,
                        candidate_surrogate: *matched_surrogate,
                    },
                )
                .map_err(|e| self.response_error(scope.task, e))?;
            let identity = columnar_row_identity(scope.schema, &new_row, slot);
            let body = nodedb_types::value_to_msgpack(&Value::Array(new_row)).map_err(|e| {
                self.response_error(
                    scope.task,
                    ErrorCode::Internal {
                        detail: format!("columnar update: row encode failed: {e}"),
                    },
                )
            })?;
            self.stage_columnar_put_resolved(
                scope.txn_id,
                scope.coll_key,
                slot,
                wal_surrogate,
                &identity,
                body,
            )
            .map_err(|e| self.response_error(scope.task, e))?;
        }
        Ok((affected, post_images))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use nodedb_columnar::pk_index::encode_pk;
    use nodedb_physical::physical_plan::{
        ColumnarInsertIntent, ColumnarOp, PhysicalPlan, UpdateValue, written_collections,
    };
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarImageWalRecord, ColumnarSchema};
    use nodedb_types::{
        DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate, SystemTimeScope, Value,
    };

    use super::*;
    use crate::bridge::envelope::{Admission, ExemptReason, Status};
    use crate::bridge::scan_filter::{FilterOp, ScanFilter};
    use crate::control::wal_replication::transaction_redo::sum_targets::redo_sum_targets;
    use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
    use crate::data::executor::handlers::columnar_read::ColumnarScanParams;
    use crate::data::executor::handlers::columnar_write::ColumnarInsertParams;
    use crate::data::executor::handlers::transaction::redo_apply::CommittedRedo;
    use crate::data::executor::response_codec::{
        RowContext, decode_payload_value, decode_row_payload_value,
    };
    use crate::types::Lsn;
    use crate::wal::RedoRecord;

    const TID: u64 = 1;

    fn test_schema() -> ColumnarSchema {
        ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::String).with_primary_key(),
            ColumnDef::required("v", ColumnType::Int64),
            ColumnDef::required("note", ColumnType::String),
        ])
        .expect("valid schema")
    }

    fn schema_bytes() -> Vec<u8> {
        zerompk::to_msgpack_vec(&test_schema()).expect("encode schema")
    }

    fn coll_key(collection: &str) -> CollKey {
        (
            DatabaseId::DEFAULT,
            TenantId::new(TID),
            collection.to_string(),
        )
    }

    fn row_obj(id: &str, v: i64, note: &str) -> Value {
        Value::Object(HashMap::from([
            ("id".to_string(), Value::String(id.into())),
            ("v".to_string(), Value::Integer(v)),
            ("note".to_string(), Value::String(note.into())),
        ]))
    }

    fn stage_task(txn_id: TxnId) -> ExecutionTask {
        let mut req = make_default_task().request;
        req.txn_id = Some(txn_id);
        ExecutionTask::new(req)
    }

    fn scan_task(txn_id: Option<TxnId>) -> ExecutionTask {
        let mut req = make_default_task().request;
        req.txn_id = txn_id;
        req.admission = Admission::Exempt(ExemptReason::Read);
        ExecutionTask::new(req)
    }

    fn eq_id_filter(id: &str) -> Vec<u8> {
        zerompk::to_msgpack_vec(&vec![ScanFilter {
            field: "id".to_string(),
            op: FilterOp::Eq,
            value: Value::String(id.into()),
            clauses: Vec::new(),
            expr: None,
        }])
        .expect("encode filter")
    }

    fn literal_update(col: &str, val: Value) -> (String, UpdateValue) {
        (
            col.to_string(),
            UpdateValue::Literal(nodedb_types::value_to_msgpack(&val).expect("encode update")),
        )
    }

    fn insert_plan(
        collection: &str,
        row: Value,
        surrogate: u32,
        intent: ColumnarInsertIntent,
        on_conflict_updates: Vec<(String, UpdateValue)>,
    ) -> PhysicalPlan {
        PhysicalPlan::Columnar(ColumnarOp::Insert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
            payload: nodedb_types::value_to_msgpack(&Value::Array(vec![row]))
                .expect("encode row payload"),
            format: "msgpack".into(),
            intent,
            on_conflict_updates,
            surrogates: vec![Surrogate::new(surrogate)],
            schema_bytes: schema_bytes(),
            provenance: None,
            wal_lsn: None,
            system_from: None,
            restored_versions: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: Vec::new(),
        })
    }

    fn update_plan(
        collection: &str,
        filters: Vec<u8>,
        updates: Vec<(String, UpdateValue)>,
    ) -> PhysicalPlan {
        PhysicalPlan::Columnar(ColumnarOp::Update {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
            filters,
            updates,
            system_from: None,
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            system_time: SystemTimeScope::Current,
            returning: None,
            rls_filters: Vec::new(),
        })
    }

    fn delete_plan(collection: &str, filters: Vec<u8>) -> PhysicalPlan {
        PhysicalPlan::Columnar(ColumnarOp::Delete {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
            filters,
            system_from: None,
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            system_time: SystemTimeScope::Current,
            returning: None,
            rls_filters: Vec::new(),
            limit: None,
        })
    }

    fn seed_base_row(core: &mut CoreLoop, collection: &str, row: Value, surrogate: u32) {
        let payload = nodedb_types::value_to_msgpack(&Value::Array(vec![row])).expect("payload");
        let sb = schema_bytes();
        let surrogates = [Surrogate::new(surrogate)];
        let resp = core.execute_columnar_insert(
            &make_default_task(),
            ColumnarInsertParams {
                collection,
                payload: &payload,
                format: "msgpack",
                intent: ColumnarInsertIntent::Insert,
                on_conflict_updates: &[],
                surrogates: &surrogates,
                schema_bytes: &sb,
                provenance: None,
                system_from: None,
                restored_versions: &[],
                rls_write_check: &RlsWriteCheck::NoPolicyApplies,
                returning: None,
                rls_filters: &[],
                spatial_undo: None,
            },
        );
        assert_eq!(
            resp.status,
            Status::Ok,
            "seed base row: {:?}",
            resp.error_code
        );
    }

    fn affected_count(resp: &Response) -> i64 {
        assert_eq!(
            resp.status,
            Status::Ok,
            "unexpected error: {:?}",
            resp.error_code
        );
        match decode_payload_value(resp.payload.as_bytes()).expect("decode affected") {
            Value::Object(map) => match map.get("affected") {
                Some(Value::Integer(n)) => *n,
                other => panic!("missing integer affected field: {other:?}"),
            },
            other => panic!("expected object payload: {other:?}"),
        }
    }

    fn scan_tuples(
        core: &mut CoreLoop,
        collection: &str,
        txn_id: Option<TxnId>,
    ) -> Vec<(String, i64, String)> {
        let task = scan_task(txn_id);
        let resp = core.execute_columnar_scan(
            &task,
            ColumnarScanParams {
                collection,
                projection: &[],
                limit: usize::MAX,
                filters: &[],
                rls_filters: &[],
                sort_keys: &[],
                system_time: SystemTimeScope::Current,
                valid_at_ms: None,
                prefilter: None,
                computed_columns: &[],
                txn_id,
            },
        );
        assert_eq!(
            resp.status,
            Status::Ok,
            "scan failed: {:?}",
            resp.error_code
        );
        let rows = match decode_row_payload_value(resp.payload.as_bytes(), RowContext::Flat)
            .expect("decode scan")
        {
            Value::Array(rows) => rows,
            other => panic!("expected row array: {other:?}"),
        };
        let mut out: Vec<(String, i64, String)> = rows
            .into_iter()
            .map(|r| match r {
                Value::Object(m) => {
                    let id = match m.get("id") {
                        Some(Value::String(s)) => s.clone(),
                        other => panic!("bad id: {other:?}"),
                    };
                    let v = match m.get("v") {
                        Some(Value::Integer(n)) => *n,
                        other => panic!("bad v: {other:?}"),
                    };
                    let note = match m.get("note") {
                        Some(Value::String(s)) => s.clone(),
                        other => panic!("bad note: {other:?}"),
                    };
                    (id, v, note)
                }
                other => panic!("expected object row: {other:?}"),
            })
            .collect();
        out.sort();
        out
    }

    fn resolve_and_commit(
        core: &mut CoreLoop,
        txn_id: TxnId,
        plans: &[PhysicalPlan],
    ) -> RedoRecord {
        let task = make_default_task();
        let resolved = core.execute_resolve_txn(&task, TID, txn_id, plans);
        assert_eq!(
            resolved.status,
            Status::Ok,
            "resolve failed: {:?}",
            resolved.error_code
        );
        let redo_bytes = resolved.payload.as_bytes().to_vec();
        let redo = RedoRecord::from_bytes(&redo_bytes).expect("decode redo record");
        let collections = written_collections(plans);
        let sum_targets = redo_sum_targets(plans);
        let mut install_req = task.request.clone();
        install_req.wal_lsn = Some(Lsn::new(txn_id.as_u64()));
        let install_task = ExecutionTask::new(install_req);
        let apply = core.execute_apply_transaction_redo(
            &install_task,
            TID,
            CommittedRedo {
                redo: &redo_bytes,
                collections: &collections,
                sum_targets: &sum_targets,
                pins: &Default::default(),
            },
        );
        assert_eq!(
            apply.status,
            Status::Ok,
            "apply failed: {:?}",
            apply.error_code
        );
        core.drop_overlay_entry(txn_id).expect("drop overlay");
        redo
    }

    #[test]
    fn pk_moving_update_then_reinsert_old_pk_with_colliding_surrogate_preserves_both_rows() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let coll = "col_move_reinsert";
        seed_base_row(&mut core, coll, row_obj("A", 10, "orig"), 1);

        let txn = TxnId::new(101);
        let st = stage_task(txn);

        let move_op = update_plan(
            coll,
            eq_id_filter("A"),
            vec![
                literal_update("id", Value::String("B".into())),
                literal_update("v", Value::Integer(20)),
            ],
        );
        assert_eq!(
            affected_count(&core.execute_stage_write(&st, TID, &move_op)),
            1
        );

        // Re-inserting 'A' with colliding planner surrogate 1 must succeed and
        // allocate a fresh synthetic slot without clobbering moved 'B' in slot 1.
        let reinsert_op = insert_plan(
            coll,
            row_obj("A", 30, "reinserted"),
            1,
            ColumnarInsertIntent::InsertUnique,
            Vec::new(),
        );
        assert_eq!(
            affected_count(&core.execute_stage_write(&st, TID, &reinsert_op)),
            1
        );
        assert_eq!(
            scan_tuples(&mut core, coll, Some(txn)),
            vec![
                ("A".to_string(), 30, "reinserted".to_string()),
                ("B".to_string(), 20, "orig".to_string()),
            ]
        );

        // Follow-up in-txn UPDATE on the collision-remapped row 'A' keeps 'B' untouched.
        let update_reinsert = update_plan(
            coll,
            eq_id_filter("A"),
            vec![literal_update("v", Value::Integer(35))],
        );
        assert_eq!(
            affected_count(&core.execute_stage_write(&st, TID, &update_reinsert)),
            1
        );
        assert_eq!(
            scan_tuples(&mut core, coll, Some(txn)),
            vec![
                ("A".to_string(), 35, "reinserted".to_string()),
                ("B".to_string(), 20, "orig".to_string()),
            ]
        );

        let redo = resolve_and_commit(&mut core, txn, &[move_op, reinsert_op, update_reinsert]);
        assert_eq!(redo.ops.len(), 1);
        let img_rec: ColumnarImageWalRecord =
            zerompk::from_msgpack(&redo.ops[0].payload).expect("decode columnar image record");
        assert_eq!(img_rec.rows.len(), 2);
        assert!(img_rec.rows.iter().all(|r| r.surrogate == 1));

        assert_eq!(
            scan_tuples(&mut core, coll, None),
            vec![
                ("A".to_string(), 35, "reinserted".to_string()),
                ("B".to_string(), 20, "orig".to_string()),
            ]
        );
        for (id, v, note) in [("A", 35, "reinserted"), ("B", 20, "orig")] {
            let row = core
                .read_columnar_row_by_pk(&coll_key(coll), &encode_pk(&Value::String(id.into())))
                .expect("read pk")
                .expect("row present after commit");
            assert_eq!(
                row,
                vec![
                    Value::String(id.into()),
                    Value::Integer(v),
                    Value::String(note.into()),
                ]
            );
        }
    }

    #[test]
    fn pk_moving_update_rejects_duplicate_insert_on_new_pk_and_merges_on_conflict() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let coll = "col_move_dup_b";
        seed_base_row(&mut core, coll, row_obj("A", 10, "orig"), 1);

        let txn = TxnId::new(102);
        let st = stage_task(txn);

        let move_op = update_plan(
            coll,
            eq_id_filter("A"),
            vec![literal_update("id", Value::String("B".into()))],
        );
        assert_eq!(
            affected_count(&core.execute_stage_write(&st, TID, &move_op)),
            1
        );

        // Staged UPDATE moved slot 1 onto 'B', so duplicate INSERT 'B' must be rejected.
        for dup_surrogate in [2u32, 1u32] {
            let dup_insert = insert_plan(
                coll,
                row_obj("B", 99, "dup"),
                dup_surrogate,
                ColumnarInsertIntent::InsertUnique,
                Vec::new(),
            );
            let resp = core.execute_stage_write(&st, TID, &dup_insert);
            assert_eq!(resp.status, Status::Error, "duplicate B must fail");
            assert!(
                matches!(
                    resp.error_code.as_deref(),
                    Some(ErrorCode::RejectedConstraint { constraint, .. }) if constraint == "unique"
                ),
                "unexpected error: {:?}",
                resp.error_code
            );
        }

        // ON CONFLICT DO NOTHING detects staged 'B' and skips.
        let if_absent = insert_plan(
            coll,
            row_obj("B", 99, "dup"),
            3,
            ColumnarInsertIntent::InsertIfAbsent,
            Vec::new(),
        );
        assert_eq!(
            affected_count(&core.execute_stage_write(&st, TID, &if_absent)),
            0
        );

        // ON CONFLICT DO UPDATE resolves staged 'B' by PK and merges cleanly.
        let on_conflict = insert_plan(
            coll,
            row_obj("B", 99, "ignored"),
            4,
            ColumnarInsertIntent::Put,
            vec![literal_update("v", Value::Integer(42))],
        );
        assert_eq!(
            affected_count(&core.execute_stage_write(&st, TID, &on_conflict)),
            1
        );
        assert_eq!(
            scan_tuples(&mut core, coll, Some(txn)),
            vec![("B".to_string(), 42, "orig".to_string())]
        );

        resolve_and_commit(&mut core, txn, &[move_op, on_conflict]);
        assert!(
            core.read_columnar_row_by_pk(&coll_key(coll), &encode_pk(&Value::String("A".into())))
                .expect("read A")
                .is_none(),
            "old key 'A' must not remain after PK move"
        );
        assert_eq!(
            scan_tuples(&mut core, coll, None),
            vec![("B".to_string(), 42, "orig".to_string())]
        );
    }

    #[test]
    fn two_live_base_rows_sharing_one_surrogate_operate_independently_in_txn() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let coll = "col_shared_surr";
        let ck = coll_key(coll);

        let seed_shared = |core: &mut CoreLoop| {
            let mut engine = nodedb_columnar::MutationEngine::new(coll.to_string(), test_schema());
            engine
                .insert_with_surrogate(
                    &[
                        Value::String("A".into()),
                        Value::Integer(1),
                        Value::String("first".into()),
                    ],
                    Surrogate::new(10),
                    1,
                )
                .expect("seed A");
            // PK-changing update preserves surrogate 10 onto B, then inserting A reuses 10.
            engine
                .update(
                    &Value::String("A".into()),
                    &[
                        Value::String("B".into()),
                        Value::Integer(1),
                        Value::String("first".into()),
                    ],
                    None,
                    2,
                )
                .expect("move A->B");
            engine
                .insert_with_surrogate(
                    &[
                        Value::String("A".into()),
                        Value::Integer(2),
                        Value::String("second".into()),
                    ],
                    Surrogate::new(10),
                    3,
                )
                .expect("reuse surrogate 10");
            let shared_count = engine
                .scan_memtable_rows_with_surrogates()
                .filter(|r| matches!(r, Ok((Some(s), _)) if s.as_u32() == 10))
                .count();
            assert_eq!(shared_count, 2, "both live rows share surrogate 10");
            core.columnar_engines.insert(ck.clone(), engine);
        };

        // Part (a): deleting only 'A' in txn must keep sibling 'B' (same surrogate 10) visible.
        seed_shared(&mut core);
        let txn1 = TxnId::new(103);
        let del_a = delete_plan(coll, eq_id_filter("A"));
        assert_eq!(
            affected_count(&core.execute_stage_write(&stage_task(txn1), TID, &del_a)),
            1
        );
        assert_eq!(
            scan_tuples(&mut core, coll, Some(txn1)),
            vec![("B".to_string(), 1, "first".to_string())],
            "sibling row B sharing surrogate 10 must stay visible after deleting A"
        );
        resolve_and_commit(&mut core, txn1, &[del_a]);
        assert_eq!(
            scan_tuples(&mut core, coll, None),
            vec![("B".to_string(), 1, "first".to_string())]
        );

        // Part (b): DML affecting BOTH rows sharing surrogate 10 keeps both distinct.
        let dir2 = tempfile::tempdir().expect("tempdir2");
        let (mut core2, _tx2, _rx2) = make_core_with_dir(dir2.path());
        seed_shared(&mut core2);
        let txn2 = TxnId::new(104);
        let bump_all = update_plan(
            coll,
            Vec::new(),
            vec![literal_update("v", Value::Integer(100))],
        );
        assert_eq!(
            affected_count(&core2.execute_stage_write(&stage_task(txn2), TID, &bump_all)),
            2
        );
        assert_eq!(
            scan_tuples(&mut core2, coll, Some(txn2)),
            vec![
                ("A".to_string(), 100, "second".to_string()),
                ("B".to_string(), 100, "first".to_string()),
            ]
        );
        let redo2 = resolve_and_commit(&mut core2, txn2, &[bump_all]);
        let img2: ColumnarImageWalRecord =
            zerompk::from_msgpack(&redo2.ops[0].payload).expect("decode bump redo");
        assert_eq!(img2.rows.len(), 2);
        assert!(img2.rows.iter().all(|r| r.surrogate == 10));
        assert_eq!(
            scan_tuples(&mut core2, coll, None),
            vec![
                ("A".to_string(), 100, "second".to_string()),
                ("B".to_string(), 100, "first".to_string()),
            ]
        );

        // Deleting both shared-surrogate rows removes both cleanly on commit.
        let txn3 = TxnId::new(105);
        let del_all = delete_plan(coll, Vec::new());
        assert_eq!(
            affected_count(&core2.execute_stage_write(&stage_task(txn3), TID, &del_all)),
            2
        );
        assert!(scan_tuples(&mut core2, coll, Some(txn3)).is_empty());
        resolve_and_commit(&mut core2, txn3, &[del_all]);
        assert!(scan_tuples(&mut core2, coll, None).is_empty());
    }
}
