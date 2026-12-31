// SPDX-License-Identifier: BUSL-1.1

//! Sync snapshot rows that carry each row's stored valid interval.
//!
//! A row body holds no valid interval, so a sync snapshot row names it
//! beside the body. The envelope is
//! `{id, data, valid_from_ms, valid_until_ms}`, where `data` is the stored
//! row map verbatim. `id` is the row's document identity, the one its row
//! push names. It is never a storage key. The two bounds are the stored
//! interval of the row's current version. `[i64::MIN, i64::MAX)` is all
//! time.

use nodedb_query::msgpack_scan::{array_header, extract_field, read_i64, read_str, skip_value};

use super::super::msgpack_utils::write_str;
use super::raw::msgpack_write_array_header;

/// One sync snapshot row with its stored valid interval.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StampedRow {
    /// The row's document identity: the key of a KV row, else the identity
    /// INSERT minted for the row.
    pub id: String,
    /// The stored row map, as MessagePack.
    pub data: Vec<u8>,
    pub valid_from_ms: i64,
    pub valid_until_ms: i64,
    /// Optional Loro CRDT snapshot/update bytes for this row or collection.
    /// Omitted from the wire map when empty for full backwards compatibility.
    pub crdt_bytes: Vec<u8>,
}

/// The MessagePack marker of a signed 64-bit integer.
const INT64: u8 = 0xd3;

/// Encode `rows` as one MessagePack array of stamped envelopes. Each body
/// is written as stored, with no decode.
pub fn encode_stamped_document_rows(rows: &[StampedRow]) -> Vec<u8> {
    let data_size: usize = rows
        .iter()
        .map(|row| row.id.len() + row.data.len() + row.crdt_bytes.len() + 80)
        .sum();
    let mut buf = Vec::with_capacity(data_size + 8);
    msgpack_write_array_header(&mut buf, rows.len());
    for row in rows {
        if row.crdt_bytes.is_empty() {
            // A fixmap with four entries.
            buf.push(0x84);
        } else {
            // A fixmap with five entries.
            buf.push(0x85);
        }
        write_str(&mut buf, "id");
        write_str(&mut buf, &row.id);
        write_str(&mut buf, "data");
        buf.extend_from_slice(&row.data);
        write_str(&mut buf, "valid_from_ms");
        buf.push(INT64);
        buf.extend_from_slice(&row.valid_from_ms.to_be_bytes());
        write_str(&mut buf, "valid_until_ms");
        buf.push(INT64);
        buf.extend_from_slice(&row.valid_until_ms.to_be_bytes());
        if !row.crdt_bytes.is_empty() {
            write_str(&mut buf, "crdt_bytes");
            write_bin(&mut buf, &row.crdt_bytes);
        }
    }
    buf
}

fn write_bin(buf: &mut Vec<u8>, bytes: &[u8]) {
    let len = bytes.len();
    if let Ok(len) = u8::try_from(len) {
        buf.push(0xc4);
        buf.push(len);
    } else if let Ok(len) = u16::try_from(len) {
        buf.push(0xc5);
        buf.extend_from_slice(&len.to_be_bytes());
    } else {
        buf.push(0xc6);
        buf.extend_from_slice(&(len as u32).to_be_bytes());
    }
    buf.extend_from_slice(bytes);
}

fn read_bin(bytes: &[u8], pos: usize) -> Option<Vec<u8>> {
    let tag = *bytes.get(pos)?;
    let (start, len) = match tag {
        0xc4 => (pos + 2, usize::from(*bytes.get(pos + 1)?)),
        0xc5 => {
            let b: [u8; 2] = bytes.get(pos + 1..pos + 3)?.try_into().ok()?;
            (pos + 3, usize::from(u16::from_be_bytes(b)))
        }
        0xc6 => {
            let b: [u8; 4] = bytes.get(pos + 1..pos + 5)?.try_into().ok()?;
            (pos + 5, u32::from_be_bytes(b) as usize)
        }
        _ => return None,
    };
    bytes
        .get(start..start.checked_add(len)?)
        .map(<[u8]>::to_vec)
}

/// Split a stamped snapshot payload into its rows. Zero or more envelope
/// arrays can stand back to back, as a gathered scan joins them.
///
/// An envelope without its text id, its data or either bound is a codec
/// error: a row with no named interval is never read as all time.
pub fn scan_stamped_rows(bytes: &[u8]) -> crate::Result<Vec<StampedRow>> {
    let shape_error = |offset: usize, what: &str| crate::Error::Codec {
        detail: format!(
            "scan_stamped_rows: a {}-byte payload holds {what} at offset {offset}",
            bytes.len()
        ),
    };
    let mut rows = Vec::new();
    let mut pos = 0;
    while pos < bytes.len() {
        let (count, mut at) =
            array_header(bytes, pos).ok_or_else(|| shape_error(pos, "no row array"))?;
        for _ in 0..count {
            let end = skip_value(bytes, at).ok_or_else(|| shape_error(at, "a truncated row"))?;
            let row = bytes
                .get(at..end)
                .ok_or_else(|| shape_error(at, "a truncated row"))?;
            let id = extract_field(row, 0, "id")
                .and_then(|(start, _)| read_str(row, start))
                .ok_or_else(|| shape_error(at, "an envelope with no text id"))?;
            let (start, data_end) = extract_field(row, 0, "data")
                .ok_or_else(|| shape_error(at, "an envelope with no data"))?;
            let data = row
                .get(start..data_end)
                .ok_or_else(|| shape_error(at, "a truncated envelope"))?;
            let bound = |name: &str| {
                extract_field(row, 0, name)
                    .and_then(|(start, _)| read_i64(row, start))
                    .ok_or_else(|| shape_error(at, "an envelope with no integer valid bound"))
            };
            let crdt_bytes = extract_field(row, 0, "crdt_bytes")
                .and_then(|(start, _)| read_bin(row, start))
                .unwrap_or_default();
            rows.push(StampedRow {
                id: id.to_owned(),
                data: data.to_vec(),
                valid_from_ms: bound("valid_from_ms")?,
                valid_until_ms: bound("valid_until_ms")?,
                crdt_bytes,
            });
            at = end;
        }
        pos = at;
    }
    Ok(rows)
}

#[cfg(test)]
#[path = "stamped_tests.rs"]
mod tests;
