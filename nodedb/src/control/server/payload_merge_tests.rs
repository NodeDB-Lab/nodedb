use super::*;

/// A msgpack array of `n` small integer elements (0..n), as a standalone
/// array payload like a streamed scan chunk.
fn int_array(start: usize, n: usize) -> Vec<u8> {
    let rows: Vec<Vec<u8>> = (start..start + n).map(|i| vec![(i % 128) as u8]).collect();
    encode_msgpack_array(&rows)
}

fn is_codec_error(result: crate::Result<Vec<Vec<u8>>>) -> bool {
    matches!(result, Err(crate::Error::Codec { .. }))
}

#[test]
fn merge_concatenates_all_elements() {
    let chunks = vec![
        int_array(0, 1000),
        int_array(1000, 1000),
        int_array(2000, 500),
    ];
    let merged = merge_msgpack_arrays(&chunks).expect("merge");
    let elements = extract_msgpack_elements(&merged).expect("extract");
    assert_eq!(
        elements.len(),
        2500,
        "merging three array chunks must yield every element, not just the first chunk"
    );
}

#[test]
fn single_array_round_trips() {
    let one = int_array(0, 3);
    let merged = merge_msgpack_arrays(std::slice::from_ref(&one)).expect("merge");
    assert_eq!(extract_msgpack_elements(&merged).expect("extract").len(), 3);
}

#[test]
fn empty_input_is_empty_array() {
    let merged = merge_msgpack_arrays(&[]).expect("merge");
    assert_eq!(extract_msgpack_elements(&merged).expect("extract").len(), 0);
}

#[test]
fn an_empty_payload_holds_no_elements() {
    assert!(extract_msgpack_elements(&[]).expect("extract").is_empty());
}

/// A msgpack map, such as an array slice envelope, is not a row array.
#[test]
fn a_map_payload_is_refused() {
    // fixmap of 1: "k" => 1.
    assert!(is_codec_error(extract_msgpack_elements(&[
        0x81, 0xa1, b'k', 1
    ])));
}

/// Bytes that are not msgpack at all, such as a raw little-endian LSN,
/// are refused rather than wrapped as one element.
#[test]
fn raw_bytes_are_refused() {
    assert!(is_codec_error(extract_msgpack_elements(
        &42u64.to_le_bytes()
    )));
}

/// A header that claims more elements than the payload holds is refused,
/// never cut short at the bytes that are there.
#[test]
fn a_truncated_array_is_refused() {
    let mut payload = int_array(0, 3);
    payload.pop();
    assert!(is_codec_error(extract_msgpack_elements(&payload)));
}

/// Two arrays back to back are two payloads, not one.
#[test]
fn bytes_after_the_array_are_refused() {
    let mut payload = int_array(0, 2);
    payload.extend_from_slice(&int_array(2, 2));
    assert!(is_codec_error(extract_msgpack_elements(&payload)));
}

#[test]
fn a_non_array_payload_fails_the_merge() {
    let chunks = vec![int_array(0, 2), vec![0x81, 0xa1, b'k', 1]];
    assert!(matches!(
        merge_msgpack_arrays(&chunks),
        Err(crate::Error::Codec { .. })
    ));
}

/// fixmap of 1: "k" => `value`.
fn map_row(value: u8) -> Vec<u8> {
    vec![0x81, 0xa1, b'k', value]
}

#[test]
fn a_row_array_holds_its_rows() {
    let payload = encode_msgpack_array(&[map_row(1), map_row(2)]);
    assert_eq!(
        payload_rows(&payload).expect("rows"),
        vec![map_row(1), map_row(2)]
    );
}

#[test]
fn a_point_read_map_is_one_row() {
    assert_eq!(payload_rows(&map_row(3)).expect("rows"), vec![map_row(3)]);
}

/// A point read's bare native row is one row, never its two elements.
#[test]
fn a_point_read_native_row_is_one_row() {
    let native = zerompk::to_msgpack_vec(&nodedb_types::Value::Object(
        [("k".to_string(), nodedb_types::Value::Integer(3))].into(),
    ))
    .expect("encode native");
    assert_eq!(payload_rows(&native).expect("rows"), vec![native.clone()]);
    let merged = merge_payload_rows(std::slice::from_ref(&native)).expect("merge");
    assert_eq!(
        extract_msgpack_elements(&merged).expect("extract"),
        vec![native]
    );
}

#[test]
fn an_empty_payload_holds_no_rows() {
    assert!(payload_rows(&[]).expect("rows").is_empty());
}

/// A map followed by more bytes is not one row.
#[test]
fn a_map_with_trailing_bytes_is_not_a_row() {
    let mut payload = map_row(1);
    payload.push(0x01);
    assert!(is_codec_error(payload_rows(&payload)));
}

#[test]
fn a_scalar_payload_holds_no_rows() {
    assert!(is_codec_error(payload_rows(&[0x2a])));
}

#[test]
fn row_payloads_merge_point_reads_and_scans_in_order() {
    let payloads = vec![encode_msgpack_array(&[map_row(1)]), map_row(2), Vec::new()];
    let merged = merge_payload_rows(&payloads).expect("merge");
    assert_eq!(
        extract_msgpack_elements(&merged).expect("extract"),
        vec![map_row(1), map_row(2)]
    );
}

#[test]
fn a_scalar_payload_fails_the_row_merge() {
    let payloads = vec![encode_msgpack_array(&[map_row(1)]), vec![0x2a]];
    assert!(matches!(
        merge_payload_rows(&payloads),
        Err(crate::Error::Codec { .. })
    ));
}

#[test]
fn merge_limited_truncates_across_arrays() {
    let chunks = vec![int_array(0, 2), int_array(2, 2), int_array(4, 2)];
    let merged = merge_msgpack_arrays_limited(&chunks, 3).expect("merge");
    let elements = extract_msgpack_elements(&merged).expect("extract");
    assert_eq!(elements, vec![vec![0], vec![1], vec![2]]);
}

#[test]
fn merge_limited_zero_returns_empty_array() {
    let chunks = vec![int_array(0, 2), int_array(2, 2)];
    let merged = merge_msgpack_arrays_limited(&chunks, 0).expect("merge");
    assert!(
        extract_msgpack_elements(&merged)
            .expect("extract")
            .is_empty()
    );
}

#[test]
fn merge_limited_usize_max_keeps_all_elements() {
    let chunks = vec![int_array(0, 2), int_array(2, 2)];
    let merged = merge_msgpack_arrays_limited(&chunks, usize::MAX).expect("merge");
    let elements = extract_msgpack_elements(&merged).expect("extract");
    assert_eq!(elements, vec![vec![0], vec![1], vec![2], vec![3]]);
}

#[test]
fn merge_limited_still_rejects_corrupt_trailing_payload() {
    let chunks = vec![int_array(0, 3), vec![0x81, 0xa1, b'k', 1]];
    assert!(matches!(
        merge_msgpack_arrays_limited(&chunks, 2),
        Err(crate::Error::Codec { .. })
    ));
}
