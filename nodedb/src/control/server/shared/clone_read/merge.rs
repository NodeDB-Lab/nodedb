// SPDX-License-Identifier: BUSL-1.1

//! Pure msgpack merge/filter helpers for the clone CoW read-path.

/// If `payload` is a single row from a point-get (a msgpack map or a native
/// object `[7, {…}]`), wrap it as a 1-element msgpack array so that tombstone
/// filters and `merge_msgpack_arrays` operate on a uniform array shape. If
/// `payload` is already a row array (from a scan) or is empty, return it
/// unchanged.
pub(super) fn wrap_single_map_as_array(payload: Vec<u8>) -> Vec<u8> {
    use nodedb_query::msgpack_scan;
    if payload.is_empty() {
        return payload;
    }
    // A native object is one row, though its bytes open with an array header.
    let single_native_row = crate::data::executor::response_codec::is_native_row(&payload);
    // Already a row array — leave as-is.
    if !single_native_row && msgpack_scan::array_header(&payload, 0).is_some() {
        return payload;
    }
    // Single map row: wrap as fixarray(1) + map bytes.
    let mut buf = Vec::with_capacity(1 + payload.len());
    buf.push(0x91); // fixarray with 1 element
    buf.extend_from_slice(&payload);
    buf
}

/// Merge two msgpack arrays into one by concatenating their elements.
///
/// If either slice is empty, returns the other unchanged. Both inputs MUST
/// have been passed through `wrap_single_map_as_array` first; if either
/// non-empty input is not a valid msgpack array header an error is returned
/// — silently re-encoding a bogus header on top of the concatenated bytes
/// would corrupt downstream parsers in a way no caller could detect.
pub(super) fn merge_msgpack_arrays(a: &[u8], b: &[u8]) -> crate::Result<Vec<u8>> {
    use nodedb_query::msgpack_scan;

    if a.is_empty() {
        return Ok(b.to_vec());
    }
    if b.is_empty() {
        return Ok(a.to_vec());
    }

    let (count_a, body_a_start) = msgpack_scan::array_header(a, 0).ok_or_else(|| {
        crate::Error::Storage {
            engine: "clone_merge".into(),
            detail: format!(
                "merge_msgpack_arrays: left input is not a msgpack array (len={}, first_byte=0x{:02x})",
                a.len(),
                a.first().copied().unwrap_or(0)
            ),
        }
    })?;
    let (count_b, body_b_start) = msgpack_scan::array_header(b, 0).ok_or_else(|| {
        crate::Error::Storage {
            engine: "clone_merge".into(),
            detail: format!(
                "merge_msgpack_arrays: right input is not a msgpack array (len={}, first_byte=0x{:02x})",
                b.len(),
                b.first().copied().unwrap_or(0)
            ),
        }
    })?;
    let total = count_a + count_b;
    let body_a = &a[body_a_start..];
    let body_b = &b[body_b_start..];

    let mut buf = Vec::with_capacity(5 + body_a.len() + body_b.len());

    // Write array header for `total`.
    if total <= 15 {
        buf.push(0x90 | (total as u8));
    } else if total <= 0xFFFF {
        buf.push(0xdc);
        buf.push((total >> 8) as u8);
        buf.push(total as u8);
    } else {
        buf.push(0xdd);
        buf.push((total >> 24) as u8);
        buf.push((total >> 16) as u8);
        buf.push((total >> 8) as u8);
        buf.push(total as u8);
    }

    buf.extend_from_slice(body_a);
    buf.extend_from_slice(body_b);
    Ok(buf)
}

/// Drop the tombstoned rows of one source read's `payload`, a msgpack row
/// array.
///
/// Rows of a non-KV engine take the surrogate tombstones. KV rows take the
/// KV tombstones, by the channel that names their real key. A document
/// surrogate never names a KV row, so a KV body `id` is never read as one.
///
/// # Errors
///
/// A payload that is not a msgpack array, on either channel. A KV row with no
/// text key field. `target_collection_key` names the clone collection in the
/// error.
pub(super) fn filter_source_rows(
    rows: super::kv_read::SourceRows<'_>,
    payload: Vec<u8>,
    tombstoned: &std::collections::HashSet<u32>,
    kv_tombstoned: &std::collections::HashSet<String>,
    target_collection_key: &str,
) -> crate::Result<Vec<u8>> {
    use super::kv_read::SourceRows;
    let key_field = match rows {
        // A payload the filter cannot read keeps every row it holds,
        // tombstoned ones included. It is an error, never a pass-through.
        SourceRows::Surrogate => {
            return crate::control::clone::resolver::filter_tombstoned_rows(&payload, tombstoned)
                .ok_or_else(|| crate::Error::Storage {
                    engine: "clone_merge".into(),
                    detail: format!(
                        "source rows of '{target_collection_key}' are not a msgpack array \
                         (len={}), so their tombstones cannot be filtered",
                        payload.len()
                    ),
                });
        }
        // The clone read skips a tombstoned point read before it reads.
        SourceRows::KvPoint(_) => return Ok(payload),
        SourceRows::KvEnvelope => "id",
        SourceRows::KvBatch => "key",
    };
    filter_kv_tombstoned_rows(&payload, kv_tombstoned, key_field, target_collection_key)
}

/// Filter a msgpack array of KV rows, removing any whose `key_field` value is
/// in `tombstoned`.
///
/// A sync envelope names its real key in `"id"`. A batch-get row names it in
/// `"key"`, which `apply_kv_wrap` pairs from the plan. Rows whose key is in
/// the tombstoned set are excluded from the result. Returns a shorter array,
/// or the original bytes when nothing is filtered.
///
/// # Errors
///
/// A payload that is not a well-formed msgpack array. A row with no text
/// `key_field`: the filter cannot tell whether it is tombstoned.
/// `target_collection_key` names the clone collection in the error.
pub(super) fn filter_kv_tombstoned_rows(
    payload: &[u8],
    tombstoned: &std::collections::HashSet<String>,
    key_field: &str,
    target_collection_key: &str,
) -> crate::Result<Vec<u8>> {
    use nodedb_query::msgpack_scan;

    if tombstoned.is_empty() || payload.is_empty() {
        return Ok(payload.to_vec());
    }

    let not_an_array = || crate::Error::Storage {
        engine: "clone_merge".into(),
        detail: format!(
            "source KV rows of '{target_collection_key}' are not a msgpack array (len={})",
            payload.len()
        ),
    };
    let (count, body_start) = msgpack_scan::array_header(payload, 0).ok_or_else(not_an_array)?;

    // Walk elements, collecting start/end byte offsets for rows to keep.
    let mut kept_ranges: Vec<(usize, usize)> = Vec::with_capacity(count);
    let mut pos = body_start;
    for _ in 0..count {
        let row_start = pos;
        // Advance `pos` by one msgpack value (the row map).
        pos = msgpack_scan::skip_value(payload, pos).ok_or_else(not_an_array)?;
        let row_bytes = &payload[row_start..pos];

        // A row with no text key cannot be matched against the tombstones.
        // Returning it can hand back a tombstoned row.
        let key = msgpack_scan::extract_field(row_bytes, 0, key_field)
            .and_then(|(start, _)| msgpack_scan::read_str(row_bytes, start))
            .ok_or_else(|| crate::Error::Storage {
                engine: "clone_merge".into(),
                detail: format!(
                    "a source KV row of '{target_collection_key}' has no text '{key_field}' \
                     field (row_len={}), so its tombstone cannot be checked",
                    row_bytes.len()
                ),
            })?;

        if !tombstoned.contains(key) {
            kept_ranges.push((row_start, pos));
        }
    }

    if kept_ranges.len() == count {
        // Nothing was filtered.
        return Ok(payload.to_vec());
    }

    let kept = kept_ranges.len();
    let mut buf = Vec::with_capacity(payload.len());
    if kept <= 15 {
        buf.push(0x90 | (kept as u8));
    } else if kept <= 0xFFFF {
        buf.push(0xdc);
        buf.push((kept >> 8) as u8);
        buf.push(kept as u8);
    } else {
        buf.push(0xdd);
        buf.push((kept >> 24) as u8);
        buf.push((kept >> 16) as u8);
        buf.push((kept >> 8) as u8);
        buf.push(kept as u8);
    }
    for (start, end) in kept_ranges {
        buf.extend_from_slice(&payload[start..end]);
    }
    Ok(buf)
}

/// Replace a msgpack array with its first element's raw bytes (or empty).
/// `SingleDocument` plans dispatch a bare row; `apply_kv_wrap` misparses an
/// array as one raw scalar, garbling every field, if left wrapped.
pub(super) fn unwrap_single_row(payload: Vec<u8>) -> Vec<u8> {
    use nodedb_query::msgpack_scan;

    let Some((count, body_start)) = msgpack_scan::array_header(&payload, 0) else {
        return payload;
    };
    if count == 0 {
        return Vec::new();
    }
    match msgpack_scan::skip_value(&payload, body_start) {
        Some(end) => payload[body_start..end].to_vec(),
        None => payload,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A native point-get body is one row: it wraps to a one-row array and
    /// unwraps back to the same bytes.
    #[test]
    fn a_native_row_wraps_as_one_row() {
        let row = nodedb_types::Value::Object(std::collections::HashMap::from([(
            "id".to_string(),
            nodedb_types::Value::String("n1".into()),
        )]));
        let native = zerompk::to_msgpack_vec(&row).expect("encode native row");
        assert!(crate::data::executor::response_codec::is_native_row(
            &native
        ));
        let wrapped = wrap_single_map_as_array(native.clone());
        assert_eq!(
            nodedb_query::msgpack_scan::array_header(&wrapped, 0).map(|(n, _)| n),
            Some(1)
        );
        assert_eq!(unwrap_single_row(wrapped), native);
    }

    fn storage_detail(result: crate::Result<Vec<u8>>) -> String {
        match result {
            Err(crate::Error::Storage { engine, detail }) => {
                assert_eq!(engine, "clone_merge");
                detail
            }
            other => panic!("expected a clone_merge storage error, got {other:?}"),
        }
    }

    /// A surrogate-channel source payload that is no msgpack array is an
    /// error naming the clone. Passing it through returns tombstoned rows.
    #[test]
    fn a_malformed_surrogate_payload_is_an_error() {
        let tombstoned = std::collections::HashSet::from([1u32]);
        // A bare msgpack string: no array header.
        let payload = vec![0xa3, b'a', b'b', b'c'];
        let detail = storage_detail(filter_source_rows(
            super::super::kv_read::SourceRows::Surrogate,
            payload,
            &tombstoned,
            &std::collections::HashSet::new(),
            "db1:clone_docs",
        ));
        assert!(detail.contains("db1:clone_docs"), "{detail}");
        assert!(detail.contains("not a msgpack array"), "{detail}");
    }

    /// An array whose declared length runs past its bytes is malformed too.
    #[test]
    fn a_truncated_surrogate_array_is_an_error() {
        let tombstoned = std::collections::HashSet::from([1u32]);
        // fixarray(2) holding one empty map.
        let payload = vec![0x92, 0x80];
        let detail = storage_detail(filter_source_rows(
            super::super::kv_read::SourceRows::Surrogate,
            payload,
            &tombstoned,
            &std::collections::HashSet::new(),
            "db1:clone_docs",
        ));
        assert!(detail.contains("db1:clone_docs"), "{detail}");
    }

    /// A KV source row with no text key cannot be checked against the
    /// tombstones, so the filter refuses it.
    #[test]
    fn a_keyless_kv_row_is_an_error() {
        let kv_tombstoned = std::collections::HashSet::from(["k1".to_string()]);
        // fixarray(1) of the plain map {"value": 7}.
        let mut payload = vec![0x91, 0x81, 0xa5];
        payload.extend_from_slice(b"value");
        payload.push(0x07);
        let detail = storage_detail(filter_source_rows(
            super::super::kv_read::SourceRows::KvBatch,
            payload,
            &std::collections::HashSet::new(),
            &kv_tombstoned,
            "db1:clone_kv",
        ));
        assert!(detail.contains("db1:clone_kv"), "{detail}");
        assert!(detail.contains("'key'"), "{detail}");
    }

    /// A well-formed surrogate payload drops exactly its tombstoned rows.
    #[test]
    fn a_well_formed_surrogate_payload_drops_its_tombstones() {
        // The plain map {"id": <8 hex chars>}.
        let row = |id: &str| {
            let mut bytes = vec![0x81, 0xa2, b'i', b'd', 0xa8];
            bytes.extend_from_slice(id.as_bytes());
            bytes
        };
        let mut payload = vec![0x92];
        payload.extend_from_slice(&row("00000001"));
        payload.extend_from_slice(&row("00000002"));
        let tombstoned = std::collections::HashSet::from([1u32]);
        let filtered = filter_source_rows(
            super::super::kv_read::SourceRows::Surrogate,
            payload,
            &tombstoned,
            &std::collections::HashSet::new(),
            "db1:clone_docs",
        )
        .expect("a well-formed payload filters");
        let mut expected = vec![0x91];
        expected.extend_from_slice(&row("00000002"));
        assert_eq!(filtered, expected);
    }
}
