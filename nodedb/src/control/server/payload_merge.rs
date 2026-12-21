// SPDX-License-Identifier: BUSL-1.1

//! Merge several standalone msgpack-array payloads into one msgpack array.
//!
//! A streamed scan result arrives as multiple chunks, and each chunk is encoded
//! as its OWN msgpack array (`encode_raw_document_rows` per chunk). Downstream
//! consumers decode a single msgpack array, so the chunks must be merged into
//! one array — raw byte concatenation would leave every chunk after the first as
//! a separate trailing array that the decoder silently ignores (truncating the
//! result to the first chunk).
//!
//! [`merge_msgpack_arrays`] takes only whole msgpack arrays. A relational
//! read also answers a point read's one row as a bare msgpack map, which
//! [`payload_rows`] and [`merge_payload_rows`] read as one row. A payload of
//! any other shape is a typed error: wrapping it as one element will hand
//! the caller rows that no core produced.
//!
//! Used by both `local_dispatch::collect_bounded_response` (the per-request
//! bounded collector) and `exchange::gather_outcome` (the cross-core/vShard
//! gather).

use nodedb_query::msgpack_scan;

/// Extract individual msgpack elements from one msgpack-array payload.
///
/// An empty payload holds no elements. A payload that is not one whole
/// msgpack array is a `Codec` error: a non-array header, an element that
/// does not decode, or bytes after the last element.
pub(crate) fn extract_msgpack_elements(payload: &[u8]) -> crate::Result<Vec<Vec<u8>>> {
    if payload.is_empty() {
        return Ok(Vec::new());
    }

    let Some((count, mut pos)) = msgpack_scan::array_header(payload, 0) else {
        return Err(crate::Error::Codec {
            detail: format!(
                "payload_merge: a {}-byte payload starting with byte 0x{:02x} is not a \
                 msgpack array; only a row-array payload can merge into rows",
                payload.len(),
                payload[0]
            ),
        });
    };

    // Every element takes at least one byte, so the header cannot reserve
    // more elements than the payload has bytes left.
    let mut rows = Vec::with_capacity(count.min(payload.len() - pos));
    for index in 0..count {
        let start = pos;
        let Some(next) = msgpack_scan::skip_value(payload, pos) else {
            return Err(crate::Error::Codec {
                detail: format!(
                    "payload_merge: element {index} of a {count}-element msgpack array does \
                     not decode at offset {start} of a {}-byte payload",
                    payload.len()
                ),
            });
        };
        rows.push(payload[start..next].to_vec());
        pos = next;
    }
    if pos != payload.len() {
        return Err(crate::Error::Codec {
            detail: format!(
                "payload_merge: {} bytes follow the {count}-element msgpack array in a \
                 {}-byte payload; a payload must hold exactly one array",
                payload.len() - pos,
                payload.len()
            ),
        });
    }
    Ok(rows)
}

/// The rows one relational response payload holds, each as its raw msgpack
/// bytes.
///
/// A scan answers a msgpack array of rows. A point read answers its one row
/// as a bare msgpack map or a bare native object (`[7, {...}]`), and that
/// row is the payload's one row: a native object is never split into its two
/// array elements. An empty payload holds no rows. Any other payload is a
/// `Codec` error from [`extract_msgpack_elements`].
pub(crate) fn payload_rows(payload: &[u8]) -> crate::Result<Vec<Vec<u8>>> {
    let single_map = msgpack_scan::map_header(payload, 0).is_some()
        && msgpack_scan::skip_value(payload, 0) == Some(payload.len());
    if single_map || crate::data::executor::response_codec::is_native_row(payload) {
        return Ok(vec![payload.to_vec()]);
    }
    extract_msgpack_elements(payload)
}

/// Merge the rows of several relational response payloads into one msgpack
/// array, in order. Each payload holds its rows in a shape [`payload_rows`]
/// reads.
pub(crate) fn merge_payload_rows(payloads: &[Vec<u8>]) -> crate::Result<Vec<u8>> {
    let mut rows: Vec<Vec<u8>> = Vec::new();
    for payload in payloads {
        rows.extend(payload_rows(payload)?);
    }
    Ok(encode_msgpack_array(&rows))
}

/// Encode a list of pre-extracted msgpack elements into a single msgpack array.
pub(crate) fn encode_msgpack_array(rows: &[Vec<u8>]) -> Vec<u8> {
    let total_data: usize = rows.iter().map(|r| r.len()).sum();
    let mut out = Vec::with_capacity(total_data + 5);

    let n = rows.len();
    if n < 16 {
        out.push(0x90 | n as u8);
    } else if n <= u16::MAX as usize {
        out.push(0xdc);
        out.extend_from_slice(&(n as u16).to_be_bytes());
    } else {
        out.push(0xdd);
        out.extend_from_slice(&(n as u32).to_be_bytes());
    }

    for row in rows {
        out.extend_from_slice(row);
    }
    out
}

/// Merge several standalone msgpack-array payloads into one msgpack array
/// containing every element from every input array, in order.
///
/// Fails with the first payload [`extract_msgpack_elements`] refuses.
pub(crate) fn merge_msgpack_arrays(payloads: &[Vec<u8>]) -> crate::Result<Vec<u8>> {
    merge_msgpack_arrays_limited(payloads, usize::MAX)
}

/// Merge several standalone msgpack-array payloads into one msgpack array,
/// truncating the combined elements to at most `limit`.
///
/// Parses every input payload with [`extract_msgpack_elements`] so a corrupt
/// trailing payload still fails with `Codec` even when `limit` is reached.
pub(crate) fn merge_msgpack_arrays_limited(
    payloads: &[Vec<u8>],
    limit: usize,
) -> crate::Result<Vec<u8>> {
    let mut elements: Vec<Vec<u8>> = Vec::new();
    for payload in payloads {
        elements.extend(extract_msgpack_elements(payload)?);
    }
    elements.truncate(limit);
    Ok(encode_msgpack_array(&elements))
}

#[cfg(test)]
#[path = "payload_merge_tests.rs"]
mod tests;
