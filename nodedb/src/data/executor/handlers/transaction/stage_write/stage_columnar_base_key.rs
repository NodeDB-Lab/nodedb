// SPDX-License-Identifier: BUSL-1.1

//! Records which base row a staged columnar UPDATE or DELETE displaces.
//!
//! Each staged overlay slot holds only the row's final image or a tombstone.
//! COMMIT resolve turns that into a row-image redo record, and the record must
//! name the base row the transaction replaced by its primary key. A
//! key-changing UPDATE and a DELETE remove a row the final image does not name.
//! The key is recorded here when the slot has no prior `base_pk`, the collection
//! is not truncated, the key is currently bound in the base engine, and no other
//! slot in the overlay has already recorded displacement of that base key.

use std::collections::HashSet;

use nodedb_columnar::pk_index::encode_pk;
use nodedb_types::value::Value;

use crate::data::executor::core_loop::CoreLoop;
use crate::types::{DatabaseId, TenantId, TxnId};

impl CoreLoop {
    /// Record `pk` as the displaced base key of `slot` against a precomputed
    /// `displaced_pks` set, inserting `encode_pk(pk)` once recorded.
    pub(super) fn stage_note_columnar_base_pk_into(
        &mut self,
        txn_id: TxnId,
        coll_key: &(DatabaseId, TenantId, String),
        slot: u32,
        pk: &Value,
        displaced_pks: &mut HashSet<Vec<u8>>,
    ) -> crate::Result<()> {
        let slot_has_base_pk = self
            .txn_overlays
            .get(&txn_id)
            .map(|o| o.base_pk(coll_key, slot))
            .transpose()?
            .flatten()
            .is_some();
        if slot_has_base_pk || !self.stage_base_visible(txn_id, coll_key) {
            return Ok(());
        }
        let pk_bytes = encode_pk(pk);
        if displaced_pks.contains(&pk_bytes) {
            return Ok(());
        }
        let in_base = self
            .columnar_engines
            .get(coll_key)
            .is_some_and(|e| e.pk_index().contains(&pk_bytes));
        if !in_base {
            return Ok(());
        }
        let pk_msgpack =
            nodedb_types::value_to_msgpack(pk).map_err(|e| crate::Error::Serialization {
                format: "msgpack".into(),
                detail: format!("columnar base key of '{}': {e}", coll_key.2),
            })?;
        displaced_pks.insert(pk_bytes);
        self.txn_overlay_mut(txn_id)
            .note_base_pk(coll_key, slot, pk_msgpack)
    }
}
