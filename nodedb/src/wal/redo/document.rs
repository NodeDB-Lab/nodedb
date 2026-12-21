// SPDX-License-Identifier: BUSL-1.1

//! The decoders of the document `Put` / `Delete` redo sub-record payloads.
//!
//! Every producer writes one of two shapes per kind:
//!
//! * a put is `(collection, document_id, value, provenance, surrogate)`, or
//!   that tuple plus `(sys_from, valid_from_ms, valid_until_ms)`, or the
//!   stamped tuple plus a trailing `true` for a clone copy;
//! * a delete is `(collection, document_id, provenance, surrogate)`, or that
//!   tuple plus `sys_from`.
//!
//! The stamped form carries the version key the live write decided. Replay
//! installs the row at that exact key. Submitted transaction redo and RESTORE
//! rows are stamped. Installed write-set images use `installed_document`
//! payloads with exact storage bytes and independent public event pairs.
//!
//! The unstamped form is the pre-dispatch record of a point put, insert or
//! delete, and the opening forward record of its write group
//! (`wal_dispatch::document`). Its apply decides the version key, and the
//! stamped write-set image it journals after apply cancels the unstamped
//! record. Restart replay skips an unstamped record, and a committed-redo
//! install refuses one.
//!
//! MessagePack tuples decode only at their exact arity, so each decoder tries
//! the stamped form, then the unstamped one. A KV or graph payload decodes as
//! neither.

use nodedb_types::sync::wire::SyncProvenance;

/// The stamped put tuple.
pub(super) type StampedPut = (
    String,
    String,
    Vec<u8>,
    Option<SyncProvenance>,
    u32,
    i64,
    i64,
    i64,
);
/// The stamped put tuple of a clone copy: the stamped tuple and a trailing
/// `true`. A clone copy installs only where its row holds no version.
type CopyPut = (
    String,
    String,
    Vec<u8>,
    Option<SyncProvenance>,
    u32,
    i64,
    i64,
    i64,
    bool,
);
/// The unstamped put tuple.
type PlainPut = (String, String, Vec<u8>, Option<SyncProvenance>, u32);
/// The stamped delete tuple.
pub(super) type StampedDelete = (String, String, Option<SyncProvenance>, u32, i64);
/// The unstamped delete tuple.
type PlainDelete = (String, String, Option<SyncProvenance>, u32);

/// The version key a stamped put carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DocumentPutStamp {
    /// The system-time ordinal of the version.
    pub sys_from: i64,
    /// The valid-time lower bound. `i64::MIN` is unbounded.
    pub valid_from_ms: i64,
    /// The valid-time upper bound. `i64::MAX` is unbounded.
    pub valid_until_ms: i64,
}

/// A decoded document put sub-record.
#[derive(Debug, Clone, PartialEq)]
pub struct DocumentPutRedo {
    pub collection: String,
    /// The row's client identity.
    pub document_id: String,
    /// The MessagePack body the write path encodes into storage.
    pub value: Vec<u8>,
    pub provenance: Option<SyncProvenance>,
    /// The row's stable global surrogate.
    pub surrogate: u32,
    /// The version key of a stamped put. `None` for an unstamped one.
    pub stamp: Option<DocumentPutStamp>,
    /// A clone copy of a source row. It installs only where the row holds
    /// no version, live or deleted, so a write into the clone always wins
    /// over a copy.
    pub clone_copy: bool,
}

impl DocumentPutRedo {
    /// Decode `payload` in any form. `None` when it is no document put.
    pub fn decode(payload: &[u8]) -> Option<Self> {
        if let Ok((collection, document_id, value, provenance, surrogate, sys, vf, vu, copy)) =
            zerompk::from_msgpack::<CopyPut>(payload)
        {
            return Some(Self {
                collection,
                document_id,
                value,
                provenance,
                surrogate,
                stamp: Some(DocumentPutStamp {
                    sys_from: sys,
                    valid_from_ms: vf,
                    valid_until_ms: vu,
                }),
                clone_copy: copy,
            });
        }
        if let Ok((collection, document_id, value, provenance, surrogate, sys, vf, vu)) =
            zerompk::from_msgpack::<StampedPut>(payload)
        {
            return Some(Self {
                collection,
                document_id,
                value,
                provenance,
                surrogate,
                stamp: Some(DocumentPutStamp {
                    sys_from: sys,
                    valid_from_ms: vf,
                    valid_until_ms: vu,
                }),
                clone_copy: false,
            });
        }
        zerompk::from_msgpack::<PlainPut>(payload).ok().map(
            |(collection, document_id, value, provenance, surrogate)| Self {
                collection,
                document_id,
                value,
                provenance,
                surrogate,
                stamp: None,
                clone_copy: false,
            },
        )
    }
}

/// A decoded document delete sub-record.
#[derive(Debug, Clone, PartialEq)]
pub struct DocumentDeleteRedo {
    pub collection: String,
    /// The row's client identity.
    pub document_id: String,
    pub provenance: Option<SyncProvenance>,
    /// The row's stable global surrogate.
    pub surrogate: u32,
    /// The system-time ordinal of a stamped tombstone. `None` for an
    /// unstamped one.
    pub sys_from: Option<i64>,
}

impl DocumentDeleteRedo {
    /// Decode `payload` in either form. `None` when it is no document delete.
    pub fn decode(payload: &[u8]) -> Option<Self> {
        if let Ok((collection, document_id, provenance, surrogate, sys)) =
            zerompk::from_msgpack::<StampedDelete>(payload)
        {
            return Some(Self {
                collection,
                document_id,
                provenance,
                surrogate,
                sys_from: Some(sys),
            });
        }
        zerompk::from_msgpack::<PlainDelete>(payload).ok().map(
            |(collection, document_id, provenance, surrogate)| Self {
                collection,
                document_id,
                provenance,
                surrogate,
                sys_from: None,
            },
        )
    }
}

#[cfg(test)]
#[path = "document_tests.rs"]
mod tests;
