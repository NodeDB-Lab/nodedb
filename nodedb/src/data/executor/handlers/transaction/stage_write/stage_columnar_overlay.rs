// SPDX-License-Identifier: BUSL-1.1

//! Primary-key overlay resolution and collision-free slot allocation for
//! columnar transaction staging.
//!
//! Resolves conflicts in `BASE ∪ OVERLAY` by encoded primary key rather than
//! raw `u32` surrogate, so a deleted or moved row's tombstone, a re-insert of
//! its key under the same surrogate, and committed rows that share a surrogate
//! never collide or hide each other in the staging overlay.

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
        let (slot, wal_surrogate) =
            self.resolve_columnar_row_slot(txn_id, coll_key, overlay_idx, claimed, &target)?;
        self.stage_note_columnar_base_pk_into(
            txn_id,
            coll_key,
            slot,
            target.pk,
            &mut overlay_idx.displaced_pks,
        )?;
        Ok((slot, wal_surrogate))
    }

    /// The slot part of [`Self::resolve_and_note_columnar_slot`]: the slot
    /// the row at `target.pk_bytes` is staged on, or takes now. Records no
    /// base key.
    pub(super) fn resolve_columnar_row_slot(
        &mut self,
        txn_id: TxnId,
        coll_key: &CollKey,
        overlay_idx: &ColumnarOverlayIndex,
        claimed: &mut HashSet<u32>,
        target: &ColumnarSlotTarget<'_>,
    ) -> crate::Result<(u32, Option<u32>)> {
        let same_overlay_row = target.candidate_surrogate != 0
            && overlay_idx
                .live_slot_pks
                .get(&target.candidate_surrogate)
                .is_some_and(|pk| pk.as_slice() == target.pk_bytes);
        if same_overlay_row {
            claimed.insert(target.candidate_surrogate);
            Ok((target.candidate_surrogate, None))
        } else {
            self.resolve_columnar_write_slot(
                txn_id,
                coll_key,
                overlay_idx,
                claimed,
                None,
                target.candidate_surrogate,
            )
        }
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
#[path = "stage_columnar_overlay_tests.rs"]
mod tests;
