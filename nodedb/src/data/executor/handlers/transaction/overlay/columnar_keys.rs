// SPDX-License-Identifier: BUSL-1.1

//! What a transaction's overlay does to each committed row of a
//! columnar-family collection, by encoded primary key.
//!
//! A slot number does not name a committed row. A store can hold two
//! committed rows under one surrogate
//! (`nodedb_columnar::MutationEngine::shared_live_surrogates`), and a staged
//! row can sit on a slot allocated for it alone. The key names the row in
//! both cases: the slot's recorded base key names the committed row
//! it displaces, and the staged row's own key names the row it replaces.

use std::collections::{HashMap, HashSet};

use nodedb_columnar::pk_index::encode_pk;
use nodedb_types::value::Value;

use super::columnar_merge::decode_staged_row;
use super::{Staged, TxnOverlay};
use crate::data::executor::handlers::columnar_row_key::ColumnarKeyColumns;
use crate::types::{DatabaseId, TenantId};

/// What the transaction sees in place of one committed row.
#[derive(Debug, PartialEq)]
pub(super) enum BaseRowView<'a> {
    /// The committed row itself.
    Kept,
    /// No row at this key.
    Removed,
    /// The staged row of `slot`, in schema column order.
    Replaced { slot: u32, row: &'a [Value] },
}

/// The staged rows of one columnar-family collection, by encoded primary
/// key.
pub(super) struct StagedColumnarKeys {
    base_visible: bool,
    /// Keys of committed rows a slot updates or deletes.
    displaced: HashSet<Vec<u8>>,
    /// The staged row that stands at a key, with its slot.
    superseding: HashMap<Vec<u8>, (u32, Vec<Value>)>,
}

impl StagedColumnarKeys {
    /// Read every slot `overlay` stages for `coll_key`.
    ///
    /// A staged body that is no positional row has no primary key and is
    /// not listed. `Err` when a slot or a recorded base key does not read.
    pub(super) fn read(
        overlay: &TxnOverlay,
        coll_key: &(DatabaseId, TenantId, String),
        key_cols: &ColumnarKeyColumns,
    ) -> crate::Result<Self> {
        let base_visible = overlay.base_visible(coll_key);
        let mut displaced = HashSet::new();
        let mut superseding = HashMap::new();
        for item in overlay.iter_for_collection(coll_key) {
            let (slot, staged) = item?;
            let base_pk = match overlay.base_pk(coll_key, slot)? {
                Some(prior) if base_visible && !prior.is_empty() => {
                    let prior = nodedb_types::value_from_msgpack(&prior).map_err(|e| {
                        crate::Error::Serialization {
                            format: "msgpack".into(),
                            detail: format!("columnar base key of '{}': {e}", coll_key.2),
                        }
                    })?;
                    let encoded = encode_pk(&prior);
                    displaced.insert(encoded.clone());
                    Some(encoded)
                }
                _ => None,
            };
            if let Staged::Put(body) = &*staged
                && let Some(row) = decode_staged_row(body)
            {
                let put_pk = encode_pk(&key_cols.key_of(&row, &coll_key.2)?);
                // A put stands at its own key unless it moved there from
                // another key. A moved row removes the row it came from and
                // leaves a committed row that already holds the new key.
                if base_pk.as_ref().is_none_or(|base| *base == put_pk) {
                    superseding.insert(put_pk, (slot, row));
                }
            }
        }
        Ok(Self {
            base_visible,
            displaced,
            superseding,
        })
    }

    /// What the transaction sees in place of the committed row whose encoded
    /// primary key is `pk`.
    pub(super) fn view(&self, pk: &[u8]) -> BaseRowView<'_> {
        if !self.base_visible {
            return BaseRowView::Removed;
        }
        if let Some((slot, row)) = self.superseding.get(pk) {
            return BaseRowView::Replaced { slot: *slot, row };
        }
        if self.displaced.contains(pk) {
            BaseRowView::Removed
        } else {
            BaseRowView::Kept
        }
    }
}

#[cfg(test)]
#[path = "columnar_keys_tests.rs"]
mod tests;
