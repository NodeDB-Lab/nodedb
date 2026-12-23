// SPDX-License-Identifier: BUSL-1.1

//! Staging of the located rows of a columnar `ResolvedUpdate`.
//!
//! A row that keeps its primary key stays on the slot of its surrogate. A row
//! that moves to another key leaves a tombstone on the slot of its old
//! surrogate and stages its post-image under the surrogate of its new key.
//! The post-image's slot records the old key as the base row it displaces, so
//! COMMIT removes that row before it installs the image.
//!
//! Every key is checked before the first slot changes, so a refusal leaves
//! the overlay as it was.

use std::collections::HashSet;

use nodedb_columnar::pk_index::encode_pk;
use nodedb_types::Surrogate;
use nodedb_types::value::Value;

use super::stage_columnar_overlay::{ColumnarSlotTarget, StageColumnarWriteScope};
use super::stage_columnar_resolved_dml::resolved_pk_identity;
use super::stage_columnar_schema::columnar_row_identity;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_resolve::duplicate_pk_error;
use crate::data::executor::handlers::columnar_row_key::ColumnarKeyColumns;
use crate::data::executor::handlers::columnar_update_prepare::unbound_new_key;

/// One row of a resolved update, located in the transaction's view.
pub(super) struct ResolvedStageRow {
    /// The surrogate or slot the view reads the row under.
    pub(super) matched_surrogate: u32,
    pub(super) pk: Value,
    pub(super) pk_bytes: Vec<u8>,
    pub(super) new_row: Vec<Value>,
    /// The surrogate bound to the row's new key, when the write carries one.
    pub(super) new_surrogate: Option<Surrogate>,
}

impl CoreLoop {
    /// Stage every row's post-image. Answers the duplicate-key error when a
    /// moved row takes a key that another row of the view holds.
    pub(super) fn stage_columnar_resolved_rows(
        &mut self,
        scope: StageColumnarWriteScope<'_>,
        key_columns: &ColumnarKeyColumns,
        rows: Vec<ResolvedStageRow>,
    ) -> crate::Result<()> {
        let StageColumnarWriteScope {
            task: _,
            txn_id,
            coll_key,
            schema,
        } = scope;
        let collection = coll_key.2.as_str();
        let mut overlay_idx = self.columnar_overlay_index(txn_id, coll_key, schema)?;

        let old_keys: HashSet<&[u8]> = rows.iter().map(|row| row.pk_bytes.as_slice()).collect();
        let mut final_keys: HashSet<Vec<u8>> = HashSet::with_capacity(rows.len());
        // The new key's surrogate of each moved row, aligned with `rows`.
        let mut moves: Vec<Option<(Vec<u8>, Option<Surrogate>)>> = Vec::with_capacity(rows.len());
        for row in &rows {
            let new_key = encode_pk(&key_columns.key_of(&row.new_row, collection)?);
            let moved = new_key != row.pk_bytes;
            let held = moved
                && !old_keys.contains(new_key.as_slice())
                && overlay_idx.pk_exists(self, txn_id, coll_key, &new_key);
            if held || !final_keys.insert(new_key.clone()) {
                return Err(duplicate_pk_error(collection, schema, &row.new_row));
            }
            moves.push(moved.then_some((new_key, row.new_surrogate)));
        }
        let mut targets: Vec<Option<(Vec<u8>, Surrogate)>> = Vec::with_capacity(rows.len());
        for moved in moves {
            targets.push(match moved {
                None => None,
                Some((new_key, Some(surrogate))) => Some((new_key, surrogate)),
                Some((_, None)) => return Err(unbound_new_key(collection)),
            });
        }

        // Every moved row leaves its old slot before any row takes a new one,
        // so rows that exchange keys do not meet on a slot.
        let mut claimed = HashSet::with_capacity(rows.len());
        for (row, _) in rows.iter().zip(&targets).filter(|(_, t)| t.is_some()) {
            let (slot, wal_surrogate) = self.resolve_columnar_row_slot(
                txn_id,
                coll_key,
                &overlay_idx,
                &mut claimed,
                &ColumnarSlotTarget {
                    pk: &row.pk,
                    pk_bytes: &row.pk_bytes,
                    candidate_surrogate: row.matched_surrogate,
                },
            )?;
            let identity = resolved_pk_identity(collection, &row.pk, slot)?;
            self.stage_columnar_tombstone_resolved(
                txn_id,
                coll_key,
                slot,
                wal_surrogate,
                &identity,
            )?;
        }
        if !claimed.is_empty() {
            overlay_idx = self.columnar_overlay_index(txn_id, coll_key, schema)?;
        }

        for (row, target) in rows.into_iter().zip(targets) {
            let (slot, wal_surrogate, identity) = match target {
                None => {
                    let (slot, wal_surrogate) = self.resolve_and_note_columnar_slot(
                        txn_id,
                        coll_key,
                        &mut overlay_idx,
                        &mut claimed,
                        ColumnarSlotTarget {
                            pk: &row.pk,
                            pk_bytes: &row.pk_bytes,
                            candidate_surrogate: row.matched_surrogate,
                        },
                    )?;
                    let identity = resolved_pk_identity(collection, &row.pk, slot)?;
                    (slot, wal_surrogate, identity)
                }
                Some((new_key, surrogate)) => {
                    let (slot, wal_surrogate) = self.resolve_columnar_write_slot(
                        txn_id,
                        coll_key,
                        &overlay_idx,
                        &mut claimed,
                        Some(&new_key),
                        surrogate.as_u32(),
                    )?;
                    self.stage_note_columnar_base_pk_into(
                        txn_id,
                        coll_key,
                        slot,
                        &row.pk,
                        &mut overlay_idx.displaced_pks,
                    )?;
                    let identity = columnar_row_identity(schema, &row.new_row, slot);
                    (slot, wal_surrogate, identity)
                }
            };
            let body = nodedb_types::value_to_msgpack(&Value::Array(row.new_row)).map_err(|e| {
                crate::Error::Serialization {
                    format: "msgpack".into(),
                    detail: format!("post-image of a resolved UPDATE on '{collection}': {e}"),
                }
            })?;
            self.stage_columnar_put_resolved(
                txn_id,
                coll_key,
                slot,
                wal_surrogate,
                &identity,
                body,
            )?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "stage_columnar_moved_rows_tests.rs"]
mod tests;
