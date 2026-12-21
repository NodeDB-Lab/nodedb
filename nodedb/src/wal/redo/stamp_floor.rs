// SPDX-License-Identifier: BUSL-1.1

//! Raise the version stamps of a session commit's redo record to the
//! system-time ordinal its record carries.
//!
//! A session commit resolves its versions before its record has an ordinal.
//! The resolve stamps each version from the core clock, one above the row's
//! newest stored version. That stamp is not reserved. The record's ordinal
//! is: the data-group leader's write gate reserves it when the record enters
//! the log, and a reservation stays open until the record installed on the
//! leader. A read cut closes only once no reservation at or below it is open
//! (`control::read_cut::reservations`).
//!
//! An unreserved stamp breaks the cut. A snapshot `S` above the resolve
//! stamp can close before the record installs, and read the row's older
//! version. The install then lands a version at or below `S`, and a commit
//! validated at `S` misses it: a lost update.
//!
//! So the write funnel raises every stamp below the record's ordinal to that
//! ordinal before it appends the record. Every version then sits at or above
//! a reserved ordinal:
//!
//! - A cut that closed before the reservation is below the ordinal, so below
//!   the version.
//! - A cut at or above the reservation waits for the install.
//!
//! The raise reads only the record and its ordinal, and the replicated entry
//! carries both. Every replica installs the same version keys, and the WAL
//! record holds the raised stamps, so restart replay installs them too.
//!
//! The raise keeps each version above the row's newest version: the resolve
//! stamp already sits above it, and a raise only moves the stamp up.

use nodedb_types::Value;
use nodedb_types::columnar::schema::TS_SYSTEM;
use nodedb_types::columnar::{
    COLUMNAR_IMAGE_KIND, ColumnarImageWalRecord, ColumnarTruncateWalRecord,
};
use nodedb_wal::record::{ENCRYPTED_FLAG, RecordType};

use super::document::{DocumentDeleteRedo, DocumentPutRedo, StampedDelete, StampedPut};
use super::node_label::NodeLabelRedo;
use super::record::{EdgeDeleteRedo, EdgePutRedo, RedoRecord, RedoSubRecord};

impl RedoRecord {
    /// Raise every version stamp below `floor` to `floor`. Returns whether a
    /// stamp moved.
    ///
    /// A sub-record that carries no stamp of its own (a KV row, a timeseries
    /// batch, an array cell, and the rest) stamps the record's ordinal at
    /// its apply, and stays as it is.
    ///
    /// `Err` when a stamped sub-record does not re-encode, or a columnar
    /// image row is not an object. `Err` too when a sub-record of a stamped
    /// kind does not decode: its stamp would stay below the floor, and a read
    /// cut at the floor would miss the version.
    pub fn raise_stamps_to(&mut self, floor: i64) -> crate::Result<bool> {
        let mut moved = false;
        for sub in &mut self.ops {
            if sub.raise_stamp_to(floor)? {
                moved = true;
            }
        }
        Ok(moved)
    }
}

impl RedoSubRecord {
    /// Raise every version stamp of this sub-record below `floor` to
    /// `floor`. Returns whether a stamp moved. A sub-record that carries no
    /// stamp of its own stays as it is. `Err` as for
    /// [`RedoRecord::raise_stamps_to`].
    pub(crate) fn raise_stamp_to(&mut self, floor: i64) -> crate::Result<bool> {
        match raised_payload(self, floor)? {
            Some(payload) => {
                self.payload = payload;
                Ok(true)
            }
            None => Ok(false),
        }
    }
}

/// The payload of `sub` with its stamps raised to `floor`, `None` when no
/// stamp of it is below `floor`.
fn raised_payload(sub: &RedoSubRecord, floor: i64) -> crate::Result<Option<Vec<u8>>> {
    let payload = sub.payload.as_slice();
    match RecordType::from_raw(sub.record_type & !ENCRYPTED_FLAG) {
        // A document put is a positional tuple, an edge put a map: neither
        // decodes as the other. A KV sub-record opens with its `kv_` tag and
        // stamps at its apply. Anything else is a damaged record.
        Some(RecordType::Put) => match DocumentPutRedo::decode(payload) {
            Some(put) => raised_document_put(put, floor),
            None if opens_with_kv_tag(payload) => Ok(None),
            None => raised_edge_put(payload, floor),
        },
        Some(RecordType::Delete) => match DocumentDeleteRedo::decode(payload) {
            Some(delete) => raised_document_delete(delete, floor),
            None if opens_with_kv_tag(payload) => Ok(None),
            None => raised_edge_delete(payload, floor),
        },
        Some(RecordType::GraphNodeLabelSet | RecordType::GraphNodeLabelRemove) => {
            raised_node_label(payload, floor)
        }
        // A columnar image travels as a timeseries batch tagged by its kind.
        Some(RecordType::TimeseriesBatch) => raised_columnar_image(payload, floor),
        Some(RecordType::ColumnarTruncate) => raised_columnar_truncate(payload, floor),
        // Every other sub-record stamps the record's ordinal at its apply.
        _ => Ok(None),
    }
}

/// Whether `payload` is a MessagePack array whose first element is a string
/// starting `kv_`: the form of every KV sub-record.
fn opens_with_kv_tag(payload: &[u8]) -> bool {
    let tag_at = match payload.first() {
        Some(0x90..=0x9f) => 1,
        Some(0xdc) => 3,
        Some(0xdd) => 5,
        _ => return false,
    };
    let text_at = match payload.get(tag_at) {
        Some(0xa0..=0xbf) => tag_at + 1,
        Some(0xd9) => tag_at + 2,
        _ => return false,
    };
    payload
        .get(text_at..)
        .is_some_and(|text| text.starts_with(b"kv_"))
}

/// Whether `payload` opens as a columnar image: a map whose first field is
/// the kind tag. Every other timeseries sub-record opens another way.
fn opens_as_columnar_image(payload: &[u8]) -> crate::Result<bool> {
    // A two-element tuple encodes the same field and value bytes as the map
    // does, after a one-byte header in each.
    let tag = zerompk::to_msgpack_vec(&("kind", COLUMNAR_IMAGE_KIND))
        .map_err(|e| undecodable("columnar image", e))?;
    Ok(matches!(payload.first(), Some(0x80..=0x8f))
        && payload
            .get(1..)
            .is_some_and(|rest| rest.starts_with(tag.get(1..).unwrap_or_default())))
}

/// The error for a stamped sub-record that does not decode. It carries the
/// decode detail and no payload bytes.
fn undecodable(what: &str, detail: impl std::fmt::Display) -> crate::Error {
    crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!(
            "redo {what} sub-record does not decode, so its version stamp cannot rise to the \
             record's ordinal; the session commit is refused: {detail}"
        ),
    }
}

/// `floor` when `stamp` sits below it.
fn below(stamp: i64, floor: i64) -> Option<i64> {
    (stamp < floor).then_some(floor)
}

fn raised_document_put(put: DocumentPutRedo, floor: i64) -> crate::Result<Option<Vec<u8>>> {
    let Some(stamp) = put.stamp else {
        return Ok(None);
    };
    let Some(sys_from) = below(stamp.sys_from, floor) else {
        return Ok(None);
    };
    let tuple: StampedPut = (
        put.collection,
        put.document_id,
        put.value,
        put.provenance,
        put.surrogate,
        sys_from,
        stamp.valid_from_ms,
        stamp.valid_until_ms,
    );
    encode(&tuple, "document put").map(Some)
}

fn raised_document_delete(
    delete: DocumentDeleteRedo,
    floor: i64,
) -> crate::Result<Option<Vec<u8>>> {
    let Some(sys_from) = delete.sys_from.and_then(|stamp| below(stamp, floor)) else {
        return Ok(None);
    };
    let tuple: StampedDelete = (
        delete.collection,
        delete.document_id,
        delete.provenance,
        delete.surrogate,
        sys_from,
    );
    encode(&tuple, "document delete").map(Some)
}

/// The raised `(system_from, applied)` of an edge version, `None` when
/// neither is below `floor`.
///
/// `applied` names the ordinal the version is applied at when it differs
/// from `system_from`, and it is never above `system_from`. Both rise to
/// `floor`, and `applied` stays only while it still differs.
fn raised_edge_stamps(
    system_from: Option<i64>,
    applied: Option<i64>,
    floor: i64,
) -> Option<(Option<i64>, Option<i64>)> {
    let system_from = system_from?;
    let applied_at = applied.unwrap_or(system_from);
    let raised_applied = below(applied_at, floor)?;
    let raised_from = system_from.max(floor);
    Some((
        Some(raised_from),
        (raised_applied != raised_from).then_some(raised_applied),
    ))
}

fn raised_edge_put(payload: &[u8], floor: i64) -> crate::Result<Option<Vec<u8>>> {
    let mut edge = zerompk::from_msgpack::<EdgePutRedo>(payload)
        .map_err(|e| undecodable("put (document or edge)", e))?;
    let Some((system_from, applied)) = raised_edge_stamps(edge.system_from, edge.applied, floor)
    else {
        return Ok(None);
    };
    edge.system_from = system_from;
    edge.applied = applied;
    encode(&edge, "edge put").map(Some)
}

fn raised_edge_delete(payload: &[u8], floor: i64) -> crate::Result<Option<Vec<u8>>> {
    let mut edge = zerompk::from_msgpack::<EdgeDeleteRedo>(payload)
        .map_err(|e| undecodable("delete (document or edge)", e))?;
    let Some((system_from, applied)) = raised_edge_stamps(edge.system_from, edge.applied, floor)
    else {
        return Ok(None);
    };
    edge.system_from = system_from;
    edge.applied = applied;
    encode(&edge, "edge delete").map(Some)
}

fn raised_node_label(payload: &[u8], floor: i64) -> crate::Result<Option<Vec<u8>>> {
    let mut label = zerompk::from_msgpack::<NodeLabelRedo>(payload)
        .map_err(|e| undecodable("graph node label", e))?;
    let Some(system_from) = label.system_from.and_then(|stamp| below(stamp, floor)) else {
        return Ok(None);
    };
    label.system_from = Some(system_from);
    label.encode().map(Some)
}

fn raised_columnar_image(payload: &[u8], floor: i64) -> crate::Result<Option<Vec<u8>>> {
    let Ok(mut record) = zerompk::from_msgpack::<ColumnarImageWalRecord>(payload) else {
        // Every other timeseries sub-record stamps at its apply.
        if opens_as_columnar_image(payload)? {
            return Err(undecodable(
                "columnar image",
                "the kind tag reads and the record does not",
            ));
        }
        return Ok(None);
    };
    if record.kind != COLUMNAR_IMAGE_KIND {
        return Ok(None);
    }
    let mut moved = false;
    for row in &mut record.rows {
        let Some(system_from) = row.system_from.and_then(|stamp| below(stamp, floor)) else {
            continue;
        };
        row.system_from = Some(system_from);
        // The post-image's `_ts_system` is the row's stamp. A delete carries
        // no image.
        if !row.image_msgpack.is_empty() {
            row.image_msgpack =
                image_with_system_time(&row.image_msgpack, system_from, &record.collection)?;
        }
        moved = true;
    }
    if !moved {
        return Ok(None);
    }
    encode(&record, "columnar image").map(Some)
}

/// `image` with its `_ts_system` column set to `system_from`. An image with
/// no such column keeps every value.
fn image_with_system_time(
    image: &[u8],
    system_from: i64,
    collection: &str,
) -> crate::Result<Vec<u8>> {
    let value =
        nodedb_types::value_from_msgpack(image).map_err(|e| crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("columnar image row of '{collection}': {e}"),
        })?;
    let Value::Object(mut columns) = value else {
        return Err(crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("columnar image row of '{collection}' is not a column object"),
        });
    };
    if let Some(cell) = columns.get_mut(TS_SYSTEM) {
        *cell = Value::Integer(system_from);
    }
    nodedb_types::value_to_msgpack(&Value::Object(columns)).map_err(|e| {
        crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("columnar image row of '{collection}': {e}"),
        }
    })
}

fn raised_columnar_truncate(payload: &[u8], floor: i64) -> crate::Result<Option<Vec<u8>>> {
    let mut record = zerompk::from_msgpack::<ColumnarTruncateWalRecord>(payload)
        .map_err(|e| undecodable("columnar truncate", e))?;
    let Some(system_from) = record.system_from.and_then(|stamp| below(stamp, floor)) else {
        return Ok(None);
    };
    record.system_from = Some(system_from);
    encode(&record, "columnar truncate").map(Some)
}

fn encode<T: zerompk::ToMessagePack>(value: &T, what: &str) -> crate::Result<Vec<u8>> {
    zerompk::to_msgpack_vec(value).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("raised {what} redo sub-record: {e}"),
    })
}

#[cfg(test)]
#[path = "stamp_floor_tests.rs"]
mod tests;
