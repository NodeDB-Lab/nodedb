// SPDX-License-Identifier: BUSL-1.1

//! Render a stored strict row as standard MessagePack, naming why it failed.
//!
//! A strict collection stores Binary Tuples. A MessagePack map stored before
//! the collection became strict is read as it is. Any other stored form is
//! corrupt: the image readers (the Event Plane, the write-set journal) never
//! receive it, so each failure carries the class that names its cause.

use nodedb_query::msgpack_scan::reader::skip_value;
use nodedb_types::columnar::StrictSchema;

use super::decode::binary_tuple_to_value;

/// Why a stored strict row did not render as MessagePack. Each class names
/// one root cause, never a row, so a report groups by it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StrictImageFault {
    /// The bytes are neither a Binary Tuple header nor one well-formed
    /// MessagePack map: a truncated or overwritten body.
    NotATuple,
    /// The tuple names schema version 0, or a version newer than the schema
    /// this core holds for the collection.
    SchemaVersion,
    /// The tuple header is valid but its column layout does not decode.
    Layout,
    /// The decoded row did not encode as MessagePack.
    Encode,
}

impl StrictImageFault {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::NotATuple => "not_a_tuple",
            Self::SchemaVersion => "schema_version",
            Self::Layout => "layout",
            Self::Encode => "encode",
        }
    }
}

/// The MessagePack image of `stored`, a row of a strict collection.
///
/// `Ok(None)` when `stored` is one well-formed MessagePack map already, so
/// the stored bytes are the image. `Ok(Some(_))` for a Binary Tuple decoded
/// against `schema`.
pub(crate) fn strict_row_to_msgpack(
    stored: &[u8],
    schema: &StrictSchema,
) -> Result<Option<Vec<u8>>, StrictImageFault> {
    let is_map_header = stored
        .first()
        .is_some_and(|&first| (0x80..=0x8F).contains(&first) || first == 0xDE || first == 0xDF);
    if is_map_header {
        return match skip_value(stored, 0) {
            Some(end) if end == stored.len() => Ok(None),
            _ => Err(StrictImageFault::NotATuple),
        };
    }
    let version = nodedb_strict::TupleDecoder::new(schema)
        .schema_version(stored)
        .map_err(|_| StrictImageFault::NotATuple)?;
    if version == 0 || version > schema.version {
        return Err(StrictImageFault::SchemaVersion);
    }
    let mut value = binary_tuple_to_value(stored, schema).ok_or(StrictImageFault::Layout)?;
    // The reserved bitemporal slots are storage bookkeeping (slot 0 holds the
    // system-time ordinal), never row contents: an event shows the row's
    // columns only, and a journalled image replays at the version key its
    // record carries.
    if let nodedb_types::value::Value::Object(map) = &mut value {
        for reserved in nodedb_types::columnar::BITEMPORAL_RESERVED_COLUMNS {
            map.remove(reserved);
        }
    }
    nodedb_types::value_to_msgpack(&value)
        .map(Some)
        .map_err(|_| StrictImageFault::Encode)
}

#[cfg(test)]
#[path = "render_tests.rs"]
mod tests;
