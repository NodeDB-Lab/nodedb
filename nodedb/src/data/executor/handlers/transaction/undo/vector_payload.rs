// SPDX-License-Identifier: BUSL-1.1

//! Undo of the payload bitmap change a restored vector-primary row's
//! install makes.
//!
//! The install takes the bitmap row of the row's live node before it and
//! adds the bitmap row of the row's live node after it. The undo removes the
//! added row and puts the taken row back. It runs before the undo of the
//! install's nodes, so every node id it names is still the node it indexed.
//! An index the rollback already removed holds no bitmap to change.

use std::collections::HashMap;

use nodedb_types::Value;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::vector_direct_row::VectorIndexKey;

/// One payload bitmap row: a live node and the lower-cased sidecar fields
/// its entries index.
#[derive(Debug, Clone, PartialEq, zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub(in crate::data::executor) struct PayloadRow {
    pub node_id: u32,
    pub fields: HashMap<String, Value>,
}

/// The payload bitmap change of one restored row.
#[derive(Debug, zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub(in crate::data::executor) struct VectorPayloadRowsUndo {
    pub index_key: VectorIndexKey,
    /// The row the install took out.
    pub removed: Option<PayloadRow>,
    /// The row the install added.
    pub inserted: Option<PayloadRow>,
}

impl CoreLoop {
    /// Reverse one restored row's payload bitmap change.
    pub(super) fn apply_undo_vector_payload_rows(&mut self, undo: VectorPayloadRowsUndo) {
        let VectorPayloadRowsUndo {
            index_key,
            removed,
            inserted,
        } = undo;
        let Some(coll) = self.vector_collections.get_mut(&index_key) else {
            return;
        };
        if let Some(row) = &inserted {
            coll.payload.delete_row(row.node_id, &row.fields);
        }
        if let Some(row) = &removed {
            coll.payload.insert_row(row.node_id, &row.fields);
        }
    }
}

#[cfg(test)]
#[path = "vector_payload_tests.rs"]
mod tests;
