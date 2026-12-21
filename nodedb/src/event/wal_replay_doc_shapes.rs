// SPDX-License-Identifier: BUSL-1.1

//! Decoders for the surrogate-carrying document `Put` / `Delete` payloads.
//!
//! A stamped record appends its version key to the plain tuple:
//!
//! * a put is `(collection, document_id, value, provenance, surrogate)`, or
//!   that tuple plus `(sys_from, valid_from_ms, valid_until_ms)`;
//! * a delete is `(collection, document_id, provenance, surrogate)`, or that
//!   tuple plus `sys_from`.
//!
//! `sys_from` is the version's system-time ordinal. An event carries its
//! millisecond, the unit `_ts_system` renders.
//!
//! `crate::wal::DocumentPutRedo` / `crate::wal::DocumentDeleteRedo` decode
//! both forms. This module maps them to the event view.

use crate::wal::{DocumentDeleteRedo, DocumentPutRedo};

/// A decoded document put.
pub(super) struct DocPut {
    pub collection: String,
    pub document_id: String,
    pub event: crate::types::document_event::DocumentPutEvent,
    /// `(system_time_ms, valid_time_ms)` the record carries: `Some` system
    /// time for a bitemporal record, the millisecond of its system-time
    /// ordinal, `None` for a plain one. A valid time of `i64::MIN` means
    /// unbounded and reads as `None`.
    pub stamps: Option<(i64, Option<i64>)>,
}

/// Decode a surrogate-carrying document put in either form.
pub(super) fn decode_doc_put(payload: &[u8]) -> crate::Result<Option<DocPut>> {
    let installed = crate::wal::redo::installed_document::InstalledDocumentRedo::<
        nodedb_physical::physical_plan::StorageMode,
    >::decode(payload)?;
    if let Some(put) = installed {
        return Ok(Some(DocPut {
            collection: put.collection,
            document_id: put.document_id,
            event: put.event,
            stamps: Some((
                nodedb_types::ordinal_to_ms(put.image.version.sys_from),
                (put.image.version.valid_from_ms != i64::MIN)
                    .then_some(put.image.version.valid_from_ms),
            )),
        }));
    }
    Ok(DocumentPutRedo::decode(payload).map(|put| DocPut {
        collection: put.collection,
        document_id: put.document_id,
        event: crate::types::document_event::DocumentPutEvent {
            new_value: put.value,
            old_value: None,
            // An unstamped put stores its version valid for all time.
            valid_interval: put.stamp.as_ref().map_or((i64::MIN, i64::MAX), |stamp| {
                (stamp.valid_from_ms, stamp.valid_until_ms)
            }),
        },
        stamps: put.stamp.map(|stamp| {
            (
                nodedb_types::ordinal_to_ms(stamp.sys_from),
                (stamp.valid_from_ms != i64::MIN).then_some(stamp.valid_from_ms),
            )
        }),
    }))
}

/// Decode a surrogate-carrying document delete in either form, as
/// `(collection, document_id)`.
pub(super) fn decode_doc_delete(payload: &[u8]) -> Option<(String, String)> {
    DocumentDeleteRedo::decode(payload).map(|delete| (delete.collection, delete.document_id))
}

#[cfg(test)]
#[path = "wal_replay_doc_shapes_tests.rs"]
mod tests;
