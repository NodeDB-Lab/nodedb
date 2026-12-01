// SPDX-License-Identifier: BUSL-1.1

use std::io::Write as _;

use nodedb_bridge::buffer::RingBuffer;
use nodedb_types::{OrdinalClock, Value};

use crate::data::executor::core_loop::{CoreLoop, CoreOpenParams, test_governor};
use crate::data::executor::response_codec::encode_binary_rows;

use super::{
    FrameStreamReader, RowSource, for_each_msgpack_array_row, resolve_first_frame_keys,
    resolve_first_row_keys,
};

fn write_staged_file(path: &std::path::Path, rows: &[Vec<u8>]) {
    let mut f = std::fs::File::create(path).expect("create staged file");
    for row in rows {
        let len = u32::try_from(row.len()).expect("row fits u32");
        f.write_all(&len.to_le_bytes()).expect("write len");
        f.write_all(row).expect("write body");
    }
    f.flush().expect("flush");
}

fn plain_row(fields: &[(&str, serde_json::Value)]) -> Vec<u8> {
    let mut map = serde_json::Map::new();
    for (k, v) in fields {
        map.insert((*k).to_string(), v.clone());
    }
    nodedb_types::json_to_msgpack(&serde_json::Value::Object(map)).expect("encode plain row")
}

fn native_row(fields: &[(&str, Value)]) -> Vec<u8> {
    let map = fields
        .iter()
        .map(|(k, v)| ((*k).to_owned(), v.clone()))
        .collect();
    zerompk::to_msgpack_vec(&Value::Object(map)).expect("encode native row")
}

fn test_core() -> (CoreLoop, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let (_req_tx, req_rx) = RingBuffer::channel(8);
    let (resp_tx, _resp_rx) = RingBuffer::channel(8);
    let core = CoreLoop::open(CoreOpenParams::unencrypted(
        0,
        req_rx,
        resp_tx,
        dir.path(),
        std::sync::Arc::new(OrdinalClock::new()),
        test_governor(),
    ))
    .expect("open test core");
    (core, dir)
}

#[test]
fn shuffle_stream_yields_rows_in_order_byte_identical() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("staged.frames");

    let rows: Vec<Vec<u8>> = vec![
        b"first-row-bytes".to_vec(),
        Vec::new(),
        vec![0u8, 1, 2, 3, 0xff, 0xfe],
        b"another".to_vec(),
    ];
    write_staged_file(&path, &rows);

    let mut reader = FrameStreamReader::open(&path).expect("open reader");
    let mut got: Vec<Vec<u8>> = Vec::new();
    while let Some(row) = reader.next_row().expect("read frame") {
        got.push(row);
    }

    assert_eq!(got, rows);
}

#[test]
fn shuffle_stream_truncated_frame_is_hard_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("truncated.frames");

    let mut f = std::fs::File::create(&path).expect("create");
    f.write_all(&10u32.to_le_bytes()).expect("write len");
    f.write_all(b"abc").expect("write short body");
    f.flush().expect("flush");

    let mut reader = FrameStreamReader::open(&path).expect("open reader");
    assert!(reader.next_row().is_err());
}

#[test]
fn msgpack_array_streams_elements_without_materializing() {
    let (core, _dir) = test_core();
    let expected = vec![
        plain_row(&[("k", serde_json::json!(1)), ("v", serde_json::json!("a"))]),
        native_row(&[("k", Value::Integer(2)), ("v", Value::String("b".into()))]),
        plain_row(&[("k", serde_json::json!(3)), ("v", serde_json::json!("c"))]),
    ];
    let payload = encode_binary_rows(&expected);

    let source = RowSource::MsgpackArray { payload };
    let mut seen = Vec::new();
    source
        .for_each(&core, |id, bytes| {
            assert_eq!(id, "");
            seen.push(bytes.to_vec());
            Ok(())
        })
        .expect("stream array rows");
    assert_eq!(seen, expected);

    let mut empty_seen = Vec::new();
    RowSource::MsgpackArray {
        payload: Vec::new(),
    }
    .for_each(&core, |_, bytes| {
        empty_seen.push(bytes.to_vec());
        Ok(())
    })
    .expect("empty payload yields zero rows");
    assert!(empty_seen.is_empty());
}

#[test]
fn msgpack_array_truncated_or_malformed_is_hard_error() {
    let mut dummy = Vec::new();
    // Truncated array claiming 2 elements but holding only 1.
    let truncated_count = vec![0x92, 0x81, 0xa1, b'k', 1];
    assert!(matches!(
        for_each_msgpack_array_row(&truncated_count, |r| {
            dummy.push(r.len());
            Ok(())
        }),
        Err(crate::Error::Codec { .. })
    ));

    // Not an array header (bare map).
    let not_array = vec![0x81, 0xa1, b'k', 1];
    assert!(matches!(
        for_each_msgpack_array_row(&not_array, |_| Ok(())),
        Err(crate::Error::Codec { .. })
    ));

    // Trailing byte past the declared array element count.
    let trailing = vec![0x91, 0x81, 0xa1, b'k', 1, 0x00];
    assert!(matches!(
        for_each_msgpack_array_row(&trailing, |_| Ok(())),
        Err(crate::Error::Codec { .. })
    ));
}

#[test]
fn resolve_first_row_keys_qualifies_bare_keys_from_first_row_only() {
    // Only inspect row 0; put corrupt trailing bytes in element 1 to prove
    // resolve_first_row_keys touches only element 0's slice.
    let r0 = native_row(&[
        ("orders.id", Value::Integer(10)),
        ("orders.region", Value::String("apac".into())),
        ("plain", Value::Integer(7)),
    ]);
    let mut payload = vec![0x92];
    payload.extend_from_slice(&r0);
    payload.push(0xc0); // second element (untouched by key lookup)

    let keys = vec![
        "id".into(),
        "plain".into(),
        "region".into(),
        "absent".into(),
    ];
    let resolved = resolve_first_row_keys(&payload, &keys).expect("resolve keys");
    assert_eq!(
        resolved,
        vec![
            "orders.id".to_string(),
            "plain".to_string(),
            "orders.region".to_string(),
            "absent".to_string(),
        ]
    );

    // Same resolution works over staged frame files via `resolve_first_frame_keys`.
    let dir = tempfile::tempdir().expect("tempdir");
    let frame_path = dir.path().join("probe.frames");
    write_staged_file(&frame_path, &[r0]);
    let framed = resolve_first_frame_keys(&frame_path, &keys).expect("resolve framed keys");
    assert_eq!(framed, resolved);
}
