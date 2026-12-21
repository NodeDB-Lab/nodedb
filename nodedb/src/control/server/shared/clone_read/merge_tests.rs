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
