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
}

/// The MessagePack marker of a signed 64-bit integer.
const INT64: u8 = 0xd3;

/// Encode `rows` as one MessagePack array of stamped envelopes. Each body
/// is written as stored, with no decode.
pub fn encode_stamped_document_rows(rows: &[StampedRow]) -> Vec<u8> {
    let data_size: usize = rows
        .iter()
        .map(|row| row.id.len() + row.data.len() + 64)
        .sum();
    let mut buf = Vec::with_capacity(data_size + 8);
    msgpack_write_array_header(&mut buf, rows.len());
    for row in rows {
        // A fixmap with four entries.
        buf.push(0x84);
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
    }
    buf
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
            rows.push(StampedRow {
                id: id.to_owned(),
                data: data.to_vec(),
                valid_from_ms: bound("valid_from_ms")?,
                valid_until_ms: bound("valid_until_ms")?,
            });
            at = end;
        }
        pos = at;
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(id: &str, valid: (i64, i64)) -> StampedRow {
        StampedRow {
            id: id.into(),
            data: nodedb_types::json_to_msgpack(&serde_json::json!({"n": 1})).expect("body"),
            valid_from_ms: valid.0,
            valid_until_ms: valid.1,
        }
    }

    #[test]
    fn stamped_rows_round_trip_with_their_bounds() {
        let rows = vec![row("a", (100, 200)), row("b", (i64::MIN, i64::MAX))];
        let bytes = encode_stamped_document_rows(&rows);
        assert_eq!(scan_stamped_rows(&bytes).expect("split"), rows);
    }

    #[test]
    fn an_envelope_with_no_bound_is_refused() {
        let unstamped = super::super::raw::encode_raw_document_rows(&[(
            "a".to_string(),
            nodedb_types::json_to_msgpack(&serde_json::json!({"n": 1})).expect("body"),
        )])
        .expect("encode");
        assert!(scan_stamped_rows(&unstamped).is_err());
    }

    #[test]
    fn an_empty_payload_holds_no_row() {
        assert!(scan_stamped_rows(&[]).expect("split").is_empty());
    }
}
