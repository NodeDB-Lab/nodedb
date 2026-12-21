// SPDX-License-Identifier: BUSL-1.1

//! Raw-msgpack passthrough encoders and the inverse decoder.
//!
//! The "raw" pattern eliminates the decode→re-encode cycle on document reads
//! by writing storage bytes directly into the response. The decoders read a
//! payload under the row shape its producer emits, which the caller states.

use super::super::msgpack_utils::write_str;
use super::rows::RowContext;

/// Encode document rows with raw MessagePack passthrough for the data field.
///
/// Each row is `(doc_id, raw_msgpack_bytes)`. The raw bytes are written directly
/// into the output without decoding to `serde_json::Value` first. This eliminates
/// the decode→re-encode cycle that was the main serialization tax on document reads.
///
/// Output format: msgpack array of `{"id": "<doc_id>", "data": <raw_msgpack_value>}`.
///
/// Visibility is `pub(crate)` (not Data-Plane-only) so the Control Plane sync
/// layer can re-encode the rows that survive shape-predicate filtering before
/// shipping a snapshot to subscribers.
pub(crate) fn encode_raw_document_rows(rows: &[(String, Vec<u8>)]) -> crate::Result<Vec<u8>> {
    let data_size: usize = rows.iter().map(|(id, d)| id.len() + d.len() + 16).sum();
    let mut buf = Vec::with_capacity(data_size + 8);

    msgpack_write_array_header(&mut buf, rows.len());

    for (id, data_bytes) in rows {
        // Write map header (2 entries: "id" and "data").
        buf.push(0x82); // fixmap with 2 entries

        write_str(&mut buf, "id");
        write_str(&mut buf, id);

        write_str(&mut buf, "data");

        // Raw passthrough: write the msgpack bytes directly as the value.
        // These bytes are already a valid msgpack map from storage.
        buf.extend_from_slice(data_bytes);
    }

    Ok(buf)
}

/// Split a gathered payload into its rows under a caller-stated row shape.
///
/// The payload is zero or more msgpack row arrays back to back, or one bare
/// row (a point read's plain map or native object). Each row yields
/// `(id, body)`:
/// - [`RowContext::ScanEnvelope`]: each row is a `{id, data}` envelope; `id`
///   is the envelope's storage key text and `body` its `data` value.
/// - [`RowContext::Flat`]: each row is the body itself and carries no
///   envelope id, so `id` is empty. A user row whose columns are `id` and
///   `data` stays whole.
///
/// Body bytes keep their encoding, plain or native. A payload in no row
/// shape, or an envelope without its `id` text or `data`, is a codec error.
fn visit_rows_in_context<F>(bytes: &[u8], context: RowContext, mut f: F) -> crate::Result<()>
where
    F: FnMut(Option<&str>, &[u8]) -> crate::Result<()>,
{
    use nodedb_query::msgpack_scan::{
        array_header, extract_field, map_header, read_str, skip_value,
    };

    let shape_error = |offset: usize, what: &str| crate::Error::Codec {
        detail: format!(
            "scan_rows_in_context: a {}-byte payload holds {what} at offset {offset}",
            bytes.len()
        ),
    };
    let visit_one = |row: &[u8], offset: usize, f: &mut F| -> crate::Result<()> {
        match context {
            RowContext::Flat => f(None, row),
            RowContext::ScanEnvelope => {
                let id = extract_field(row, 0, "id")
                    .and_then(|(start, _)| read_str(row, start))
                    .ok_or_else(|| shape_error(offset, "a scan envelope with no text id"))?;
                let (start, end) = extract_field(row, 0, "data")
                    .ok_or_else(|| shape_error(offset, "a scan envelope with no data"))?;
                let body = row
                    .get(start..end)
                    .ok_or_else(|| shape_error(offset, "a truncated scan envelope"))?;
                f(Some(id), body)
            }
        }
    };

    if map_header(bytes, 0).is_some() || super::rows::is_native_row(bytes) {
        if skip_value(bytes, 0) != Some(bytes.len()) {
            return Err(shape_error(0, "trailing bytes after one row"));
        }
        return visit_one(bytes, 0, &mut f);
    }

    let mut pos = 0;
    while pos < bytes.len() {
        let (count, mut at) =
            array_header(bytes, pos).ok_or_else(|| shape_error(pos, "no row array"))?;
        for _ in 0..count {
            let end = skip_value(bytes, at).ok_or_else(|| shape_error(at, "a truncated row"))?;
            let row = bytes
                .get(at..end)
                .ok_or_else(|| shape_error(at, "a truncated row"))?;
            visit_one(row, at, &mut f)?;
            at = end;
        }
        pos = at;
    }
    Ok(())
}

/// Stream flattened row bodies out of a gathered chunk payload under `context`
/// without allocating intermediate `Vec`s.
pub fn for_each_flat_row_in_context<F>(
    bytes: &[u8],
    context: RowContext,
    mut f: F,
) -> crate::Result<()>
where
    F: FnMut(&[u8]) -> crate::Result<()>,
{
    visit_rows_in_context(bytes, context, |_, body| f(body))
}

pub fn scan_rows_in_context(
    bytes: &[u8],
    context: RowContext,
) -> crate::Result<Vec<(String, Vec<u8>)>> {
    let mut rows = Vec::new();
    visit_rows_in_context(bytes, context, |id, body| {
        rows.push((id.unwrap_or("").to_owned(), body.to_vec()));
        Ok(())
    })?;
    Ok(rows)
}

/// Storage→relational boundary under a caller-stated row shape: flatten a
/// gathered payload into one msgpack array of flat rows.
///
/// Rows split as [`scan_rows_in_context`] splits them, and each row's body
/// becomes one flat row: under [`RowContext::ScanEnvelope`] an envelope's
/// `data`, under [`RowContext::Flat`] the row itself, so a user row whose
/// columns are `id` and `data` is never unwrapped. Row bytes keep their
/// encoding, plain or native. A payload in no row shape is a codec error.
pub fn flatten_rows_in_context(bytes: &[u8], context: RowContext) -> crate::Result<Vec<u8>> {
    let rows: Vec<Vec<u8>> = scan_rows_in_context(bytes, context)?
        .into_iter()
        .map(|(_, body)| body)
        .collect();
    Ok(encode_binary_rows(&rows))
}

/// Encode a list of pre-built binary msgpack rows into a single msgpack array.
///
/// Each row is already a valid msgpack value (typically a map). This just
/// wraps them in an array header and concatenates — zero decode.
pub fn encode_binary_rows(rows: &[Vec<u8>]) -> Vec<u8> {
    let data_size: usize = rows.iter().map(|r| r.len()).sum();
    let mut buf = Vec::with_capacity(data_size + 8);
    msgpack_write_array_header(&mut buf, rows.len());
    for row in rows {
        buf.extend_from_slice(row);
    }
    buf
}

/// Write a msgpack array header.
pub(super) fn msgpack_write_array_header(buf: &mut Vec<u8>, len: usize) {
    if len < 16 {
        buf.push(0x90 | len as u8);
    } else if len <= u16::MAX as usize {
        buf.push(0xDC);
        buf.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        buf.push(0xDD);
        buf.extend_from_slice(&(len as u32).to_be_bytes());
    }
}

#[cfg(test)]
#[path = "raw_tests.rs"]
mod tests;
