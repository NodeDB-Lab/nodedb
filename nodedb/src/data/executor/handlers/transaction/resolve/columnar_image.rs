// SPDX-License-Identifier: BUSL-1.1

//! Columnar serializer for transaction resolve. Overlay-driven.
//!
//! Every columnar write a transaction runs is staged per surrogate: a plain
//! INSERT and an `ON CONFLICT DO UPDATE` stage the row as it will exist, an
//! UPDATE stages its post-image, and a DELETE stages a tombstone. That staged
//! image is what the transaction's own reads showed. The redo record carries
//! it verbatim as one or more `columnar_image` sub-records per collection
//! (`ColumnarImageWalRecord`). Replay installs the image and never re-runs a
//! merge, a SET list or a predicate against the replaying node's state.
//!
//! * A staged put → a row with its image. When the statement that first
//!   staged the surrogate matched a base row (an UPDATE), the row also names
//!   that base row's primary key, and replay removes the base row before it
//!   installs the image. A key-changing UPDATE therefore leaves no row behind
//!   under the old key. When split by a part budget, displaced `prior_pk`
//!   removals emit in bounded chunks before post-image inserts so key swaps
//!   across chunks never collide on replay.
//! * A staged tombstone → a row with the base key and no image. A tombstone
//!   for a row the transaction itself inserted names no base row and emits
//!   nothing.
//! * A staged TRUNCATE → the `ColumnarTruncate` record ahead of the rows.
//!   The truncate removes every base row, so rows after it carry no base key.
//!   The record carries the transaction's ordinal, and the truncate ends
//!   every current key at it, raised per key.
//!
//! Rows are emitted in surrogate order within each phase, so two resolves of
//! one transaction produce byte-identical records.
//!
//! Every row carries the stamp its resolve fixed
//! (`ColumnarImageWalRow::system_from`, see `columnar_ordinal`), and replay
//! versions the row at it. In a bitemporal collection a put's image takes it
//! as its `_ts_system`, and replay closes a base key the write removes with
//! a tombstone at it. Every collection keeps the base row as history.
//!
//! Session and Calvin transactions both stage every columnar write, so both
//! resolve here.

use std::collections::BTreeMap;

use nodedb_types::columnar::ColumnarSchema;
use nodedb_wal::record::RecordType;

use super::columnar_image_chunk::{
    emit_bounded_inserts, emit_bounded_removals, emit_whole_collection,
};
use super::sink::OpSink;
use crate::control::server::wal_dispatch::encode_columnar_truncate_payload;
use crate::data::executor::handlers::transaction::overlay::TxnOverlay;
use crate::types::{DatabaseId, TenantId};
use crate::wal::RedoSubRecord;

/// What [`serialize_columnar_collection`] reads for one collection.
pub(super) struct ColumnarCollectionImages<'a> {
    pub overlay: &'a TxnOverlay,
    pub coll_key: &'a (DatabaseId, TenantId, String),
    /// The collection's engine schema. `None` when no engine exists on this
    /// core, which is legal only when the transaction staged no put.
    pub schema: Option<&'a ColumnarSchema>,
    pub schema_bytes: &'a [u8],
    /// The stamp of each staged row by surrogate. `None` when the
    /// collection has no engine on this core.
    pub stamps: Option<&'a BTreeMap<u32, i64>>,
    /// The transaction's ordinal: a staged truncate ends every current key
    /// at it, raised per key. `None` when the collection has no engine on
    /// this core.
    pub txn_ordinal: Option<i64>,
}

/// Append the truncate record (when the transaction truncated the
/// collection) and the collection's `columnar_image` sub-records to `ops`.
///
/// When `budget` is `Some(max_bytes)` and the collection displaces base keys,
/// displaced `prior_pk` removals emit in bounded chunks before post-image
/// inserts. Bitemporal same-PK replacements stay paired on one insert row so
/// replay supersedes without closing the key.
pub(super) fn serialize_columnar_collection(
    params: ColumnarCollectionImages<'_>,
    ops: &mut dyn OpSink,
    budget: Option<usize>,
) -> crate::Result<()> {
    let collection = params.coll_key.2.as_str();
    let truncated = params.overlay.is_truncated(params.coll_key);
    if truncated {
        ops.push(RedoSubRecord {
            record_type: RecordType::ColumnarTruncate as u32,
            payload: encode_columnar_truncate_payload(collection, params.txn_ordinal, false, None)?,
        });
    }
    let Some(max_bytes) = budget else {
        return emit_whole_collection(&params, truncated, ops);
    };
    let bitemporal = params.schema.is_some_and(ColumnarSchema::is_bitemporal);
    let has_base = !truncated && params.overlay.has_base_pks(params.coll_key);
    let has_puts = if has_base {
        emit_bounded_removals(&params, bitemporal, max_bytes, ops)?
    } else {
        true
    };
    if !has_base || has_puts {
        emit_bounded_inserts(&params, has_base && bitemporal, max_bytes, ops)?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "columnar_image_tests.rs"]
mod tests;
