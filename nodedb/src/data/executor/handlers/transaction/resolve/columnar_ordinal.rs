// SPDX-License-Identifier: BUSL-1.1

//! The system-time ordinal each staged columnar row of a resolve takes.
//!
//! A row of a collection that is not bitemporal takes the transaction's
//! ordinal, which the install raises per key. A bitemporal collection
//! stamps by the rule below.
//!
//! A transaction's columnar versions start from the transaction's ordinal,
//! the one its document and edge versions take (`doc_ordinal`): the Calvin
//! transaction's ordinal, else the resolve-time ordinal of the local clock.
//! Each row then rises by the rule every bitemporal write stamps by
//! (`KeyStamps`), over the keys it touches: the base key it replaces or
//! removes, and the key of its image. After a staged TRUNCATE,
//! which closes each current key at the transaction's ordinal raised above
//! its newest version, a key's newest version is that tombstone. The resolve
//! reads only base rows and the overlay, so every replica of the same base
//! raises alike, and the redo carries the stamps.

use std::collections::BTreeMap;

use nodedb_columnar::pk_index::encode_pk;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::bitemporal_time::{KeyStamps, raised_above};
use crate::data::executor::handlers::transaction::overlay::{
    Staged, TxnOverlay, decode_staged_row,
};
use crate::types::{DatabaseId, TenantId};

impl CoreLoop {
    /// The stamp of every row `overlay` staged in the columnar collection
    /// `coll_key`, by surrogate. `None` when the collection has no engine on
    /// this core.
    ///
    /// `Err` when a base key or a staged row does not decode, or a stored
    /// version does not read.
    pub(super) fn columnar_txn_stamps(
        &self,
        overlay: &TxnOverlay,
        coll_key: &(DatabaseId, TenantId, String),
        schema: Option<&nodedb_types::columnar::ColumnarSchema>,
        txn_ordinal: i64,
    ) -> crate::Result<Option<BTreeMap<u32, i64>>> {
        let Some(schema) = schema else {
            return Ok(None);
        };
        // A row of a collection that is not bitemporal versions at the
        // transaction's ordinal. The install raises it per key, by stored
        // state alone, so every replica and replay stamps alike.
        if !schema.is_bitemporal() {
            return Ok(Some(
                overlay
                    .iter_for_collection(coll_key)
                    .map(|item| item.map(|(surrogate, _)| (surrogate, txn_ordinal)))
                    .collect::<crate::Result<_>>()?,
            ));
        }
        let collection = coll_key.2.as_str();
        let truncated = overlay.is_truncated(coll_key);
        let mut batch = KeyStamps::default();
        let mut stamps = BTreeMap::new();
        // The scan yields ascending surrogates: the order the stamps follow.
        for item in overlay.iter_for_collection(coll_key) {
            let (surrogate, entry) = item?;
            let mut keys: Vec<Vec<u8>> = Vec::with_capacity(2);
            if !truncated && let Some(prior) = overlay.base_pk(coll_key, surrogate)? {
                let pk = nodedb_types::value_from_msgpack(&prior).map_err(|e| {
                    crate::Error::Serialization {
                        format: "msgpack".into(),
                        detail: format!(
                            "columnar resolve: base key of '{collection}' (surrogate \
                             {surrogate}) does not decode: {e}"
                        ),
                    }
                })?;
                keys.push(encode_pk(&pk));
            }
            if let Staged::Put(body) = &*entry {
                let values = decode_staged_row(body).ok_or_else(|| crate::Error::Internal {
                    detail: format!(
                        "columnar resolve: staged row of '{collection}' (surrogate {surrogate}) \
                         does not decode"
                    ),
                })?;
                keys.push(nodedb_columnar::pk_index::encode_pk_from_row(
                    schema, &values,
                )?);
            }
            let stamp = batch.stamp_row(txn_ordinal, keys, |key| {
                let stored = if self.columnar_engines.contains_key(coll_key) {
                    self.newest_stored_stamp(coll_key, schema, key)?
                } else {
                    None
                };
                // After a truncate a stored key's newest version is the
                // truncate's tombstone: the install closes it first.
                Ok(if truncated {
                    stored.map(|stored| raised_above(txn_ordinal, Some(stored)))
                } else {
                    stored
                })
            })?;
            stamps.insert(surrogate, stamp);
        }
        Ok(Some(stamps))
    }
}

#[cfg(test)]
#[path = "columnar_ordinal_tests.rs"]
mod tests;
