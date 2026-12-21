// SPDX-License-Identifier: BUSL-1.1

//! Document serializer for transaction resolve.
//!
//! Turns the document post-images a transaction staged into its overlay into
//! the engine-native WAL sub-record shapes the document redo replay path
//! decodes (`wal_replay_redo_document.rs`) — the SAME shapes the autocommit
//! document WAL path produces, so producer and replay share one encoding:
//!
//! * A staged value ([`Staged::Put`]) → `RecordType::Put`, the 8-tuple
//!   `(collection, document_id, value, Option<SyncProvenance>, surrogate,
//!   sys_from, valid_from_ms, valid_until_ms)`. `sys_from` is the
//!   resolve-time stamp (`doc_ordinal`), so replay restores the row on the
//!   versioned store at the version key the commit-time install uses.
//! * A staged tombstone ([`Staged::Tombstone`]) → `RecordType::Delete`, the
//!   5-tuple `(collection, document_id, Option<SyncProvenance>, surrogate,
//!   sys_from)`. The redo delete shape carries the surrogate (unlike the
//!   autocommit delete shape) because replay keys redb by
//!   `StorageKey::for_surrogate(surrogate)`. `sys_from` is the resolve-time
//!   tombstone ordinal, so every apply of the record writes the same version
//!   key.
//!
//! Every staged row is stamped as it serializes. A stamp that does not
//! resolve fails the resolve: the record never carries an unstamped
//! document write.
//!
//! ## Stored form vs replay input
//!
//! The overlay body is in STORED form, which differs by storage mode:
//!
//! * **Schemaless** collections store canonical MessagePack — emitted verbatim.
//! * **Strict** collections store a Binary Tuple, NOT MessagePack. The redo
//!   `value` is consumed on replay by `apply_point_put`, which re-encodes it
//!   via `bytes_to_binary_tuple` and therefore expects MessagePack. Emitting
//!   the Binary Tuple verbatim would fail that decode and silently drop every
//!   strict-mode row. So a strict body is decoded back to canonical MessagePack
//!   with [`strict_format::binary_tuple_to_msgpack`] — the exact `Value →
//!   MessagePack` inverse of the `MessagePack → Value → Binary Tuple` pipeline
//!   `bytes_to_binary_tuple` runs on replay, so the round-trip is lossless (no
//!   JSON intermediary that could drop type fidelity).
//!
//! ## `SyncProvenance`
//!
//! Ordinary transaction writes carry no CRDT sync provenance, so the fourth
//! tuple element is `None` — matching the autocommit redo producer and the
//! replay decoder, both of which treat it as `Option<SyncProvenance>`.
//!
//! ## Staged TRUNCATE
//!
//! A truncated collection additionally emits one `RecordType::Delete` per base
//! row the truncate removes ([`super::document_truncate::serialize_truncated_base_rows`]): the redo
//! record is all a replica installs, so every removed row travels in it. Base
//! rows superseded by an overlay entry are covered by that entry instead.
//!
//! ## Determinism
//!
//! Entries emit in the overlay's merged identity order: the key-byte order
//! of each row's encoded client identity. The order is a function of the
//! staged rows alone, so two replicas resolving the same transaction produce
//! byte-identical redo ops, and the resolve holds no row it has emitted.

use nodedb_types::RowIdentity;
use nodedb_types::columnar::StrictSchema;
use nodedb_types::sync::wire::SyncProvenance;
use nodedb_wal::record::RecordType;

use crate::data::executor::handlers::transaction::overlay::{Staged, StagedValidity, TxnOverlay};
use crate::data::executor::strict_format;
use crate::types::{DatabaseId, TenantId};
use crate::wal::RedoSubRecord;

use super::sink::OpSink;

/// The staged rows of one document collection.
#[derive(Clone, Copy)]
pub(super) struct StagedDocuments<'a> {
    pub overlay: &'a TxnOverlay,
    pub coll_key: &'a (DatabaseId, TenantId, String),
    /// `Some` for a strict (Binary Tuple) collection, `None` for a
    /// schemaless (already MessagePack) one.
    pub strict_schema: Option<&'a StrictSchema>,
}

/// Append the redo sub-records for every document post-image staged in
/// `docs` to `ops`, in the overlay's identity order. Each row's version
/// takes the stamp `sys_from_of(surrogate)` gives. A put takes the valid
/// interval `valid_of(surrogate)` gives.
///
/// A strict `Put` body is decoded back to MessagePack before emission so
/// replay's `bytes_to_binary_tuple` can re-encode it (see module docs).
pub(super) fn serialize_document_collection(
    docs: StagedDocuments<'_>,
    sys_from_of: &mut dyn FnMut(u32) -> crate::Result<i64>,
    valid_of: &mut dyn FnMut(u32) -> crate::Result<(i64, i64)>,
    ops: &mut dyn OpSink,
) -> crate::Result<()> {
    let collection = docs.coll_key.2.as_str();
    for row in staged_document_rows(docs.overlay, docs.coll_key, docs.strict_schema) {
        let row = row?;
        let sys_from = sys_from_of(row.surrogate)?;
        match row.value {
            Some(value) => {
                let prov: Option<SyncProvenance> = None;
                // The interval the put staged wins. A put that staged none
                // takes the interval `valid_of` gives.
                let (valid_from_ms, valid_until_ms) = match docs
                    .overlay
                    .staged_validity(docs.coll_key, row.surrogate)?
                {
                    StagedValidity::Interval(valid) => (valid.from_ms, valid.until_ms),
                    StagedValidity::Deleted | StagedValidity::Unstaged => valid_of(row.surrogate)?,
                };
                let payload = zerompk::to_msgpack_vec(&(
                    collection,
                    row.doc_id.as_str(),
                    value,
                    prov,
                    row.surrogate,
                    sys_from,
                    valid_from_ms,
                    valid_until_ms,
                ))
                .map_err(|e| crate::Error::Serialization {
                    format: "msgpack".into(),
                    detail: format!("document resolve put: {e}"),
                })?;
                ops.push(RedoSubRecord {
                    record_type: RecordType::Put as u32,
                    payload,
                });
            }
            None => ops.push(delete_sub_record(
                collection,
                &row.doc_id,
                row.surrogate,
                sys_from,
            )?),
        }
    }
    Ok(())
}

/// One document row a transaction staged for `coll_key`, as its redo entry
/// writes it.
pub(super) struct StagedDocumentRow {
    pub doc_id: RowIdentity,
    pub surrogate: u32,
    /// The redo `value` of a put. `None` for a delete.
    pub value: Option<Vec<u8>>,
}

/// Every document row staged in `overlay` for `coll_key`, in the overlay's
/// identity order, with the value its redo put carries. The resolve
/// serializes these rows, and the Calvin stage judges them at its commit
/// boundary. The walk holds one row at a time.
pub(super) fn staged_document_rows<'a>(
    overlay: &'a TxnOverlay,
    coll_key: &(DatabaseId, TenantId, String),
    strict_schema: Option<&'a StrictSchema>,
) -> impl Iterator<Item = crate::Result<StagedDocumentRow>> + 'a {
    overlay
        .iter_staged_bindings_for_collection(coll_key)
        .map(move |item| {
            let (doc_id, surrogate, staged) = item?;
            let value = match &*staged {
                Staged::Put(body) => Some(redo_put_value(body, strict_schema, &doc_id)?),
                Staged::Tombstone => None,
            };
            Ok(StagedDocumentRow {
                doc_id,
                surrogate,
                value,
            })
        })
}

/// The redo `value` of the staged put `body` of row `doc_id`: the body a
/// replay hands to `apply_point_put`. A strict Binary Tuple decodes back to
/// MessagePack (see module docs). A schemaless body is its own value.
pub(in crate::data::executor) fn redo_put_value(
    body: &[u8],
    strict_schema: Option<&StrictSchema>,
    doc_id: &RowIdentity,
) -> crate::Result<Vec<u8>> {
    match strict_schema {
        Some(schema) => strict_format::binary_tuple_to_msgpack(body, schema).ok_or_else(|| {
            crate::Error::Storage {
                engine: "binary_tuple".into(),
                detail: format!(
                    "document resolve: failed to decode Binary Tuple for staged put of \
                         '{doc_id}'"
                ),
            }
        }),
        None => Ok(body.to_vec()),
    }
}

/// The `RecordType::Delete` redo sub-record for one row:
/// `(collection, document_id, Option<SyncProvenance>, surrogate, sys_from)`,
/// where `sys_from` is the tombstone's system-time ordinal.
pub(super) fn delete_sub_record(
    collection: &str,
    doc_id: &RowIdentity,
    surrogate: u32,
    sys_from: i64,
) -> crate::Result<RedoSubRecord> {
    let prov: Option<SyncProvenance> = None;
    let payload =
        zerompk::to_msgpack_vec(&(collection, doc_id.as_str(), prov, surrogate, sys_from))
            .map_err(|e| crate::Error::Serialization {
                format: "msgpack".into(),
                detail: format!("document resolve delete: {e}"),
            })?;
    Ok(RedoSubRecord {
        record_type: RecordType::Delete as u32,
        payload,
    })
}

#[cfg(test)]
#[path = "document_tests.rs"]
mod tests;
