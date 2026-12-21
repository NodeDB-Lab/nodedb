use super::*;
use crate::data::executor::handlers::graph_match::{
    encode_match_envelope, encode_match_envelope_raw,
};
use crate::engine::graph::pattern::executor::{BindingRow, UnresolvedExpansion, VarLenResume};
use nodedb_query::msgpack_scan::writer::{write_kv_raw, write_map_header};

fn row(pairs: &[(&str, &str)]) -> BindingRow {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), nodedb_types::Value::String(v.to_string())))
        .collect()
}

fn resume_cursor() -> VarLenResume {
    VarLenResume {
        triple_idx: 2,
        source_row: row(&[("a", "alice"), ("b", "bob")]),
        frontier: vec![
            ("bob".into(), "alice->bob".into()),
            ("carol".into(), "alice->carol".into()),
        ],
        depth: 3,
    }
}

/// Round-trip the `{rows, frontier}` envelope: encode in the handler shape,
/// decode in the broadcast unwrap path, assert rows AND frontier survive.
#[test]
fn envelope_round_trips_rows_and_frontier() {
    let rows = vec![row(&[("a", "alice"), ("b", "bob")]), row(&[("a", "carol")])];
    let frontier = vec![UnresolvedExpansion {
        binding_var: "b".into(),
        node_name: "bob".into(),
        triple_idx: 1,
        partial_row: row(&[("a", "alice"), ("b", "bob")]),
    }];

    let payload = encode_match_envelope(&rows, &frontier, &[]).unwrap();
    let decoded = decode_match_envelope(&payload).unwrap();
    assert!(decoded.resume.is_empty());

    // Rows preserved: 2 elements. Merging them back into a bare array
    // reproduces the exact `rows` map values embedded in the envelope —
    // compare against the SAME bytes the envelope carries (a second
    // independent `rows_to_msgpack` call can differ only in HashMap key
    // order, so we reconstruct the expected bare array from the envelope's
    // own `rows` field rather than re-serializing).
    assert_eq!(decoded.row_elements.len(), 2);
    let merged = encode_msgpack_array(&decoded.row_elements);
    let envelope_rows = map_value_raw(&payload, MATCH_ENVELOPE_ROWS_KEY).unwrap();
    assert_eq!(
        merged, envelope_rows,
        "merged rows must equal the envelope's bare rows array byte-for-byte"
    );
    // And each decoded row's bindings are intact regardless of key order:
    // every row is a native tagged object.
    let decoded_rows: Vec<nodedb_types::Value> = zerompk::from_msgpack(&merged).unwrap();
    assert_eq!(
        decoded_rows,
        rows.iter()
            .cloned()
            .map(nodedb_types::Value::Object)
            .collect::<Vec<_>>()
    );

    // Frontier preserved.
    assert_eq!(decoded.frontier.len(), 1);
    assert_eq!(decoded.frontier[0].node_name, "bob");
    assert_eq!(decoded.frontier[0].binding_var, "b");
    assert_eq!(decoded.frontier[0].triple_idx, 1);
    assert_eq!(
        decoded.frontier[0]
            .partial_row
            .get("a")
            .and_then(nodedb_types::Value::as_str),
        Some("alice")
    );
}

/// Empty rows + empty frontier (the empty-partition / single-node case):
/// the merged rows payload is an empty bare msgpack array and the frontier
/// is empty.
#[test]
fn envelope_round_trips_empty() {
    let payload = encode_match_envelope(&[], &[], &[]).unwrap();
    let decoded = decode_match_envelope(&payload).unwrap();
    assert!(decoded.row_elements.is_empty());
    assert!(decoded.frontier.is_empty());
    assert!(decoded.resume.is_empty());
    let merged = encode_msgpack_array(&decoded.row_elements);
    let expected = crate::engine::graph::pattern::executor::rows_to_msgpack(&[]).unwrap();
    assert_eq!(merged, expected);
}

/// The truncation resume cursor survives the envelope round-trip with every
/// field intact: triple_idx, source_row, the `(local_id, path)` frontier
/// pairs, and depth. Exercised via BOTH the `&[BindingRow]` encoder and the
/// pre-merged-bytes `_raw` encoder (the cross-node path) so they stay in
/// lockstep.
#[test]
fn envelope_round_trips_resume_cursor() {
    let rows = vec![row(&[("a", "alice"), ("b", "bob")])];
    let cursor = resume_cursor();

    // `&[BindingRow]` encoder (DP handler shape).
    let payload = encode_match_envelope(&rows, &[], std::slice::from_ref(&cursor)).unwrap();
    let decoded = decode_match_envelope(&payload).unwrap();
    assert_eq!(decoded.resume.len(), 1);
    assert_eq!(decoded.resume[0], cursor);

    // `_raw` encoder (node-level re-wrap onto the cross-node wire). Two
    // cursors (two capping cores) must BOTH survive — never collapsed to one.
    let rows_array = crate::engine::graph::pattern::executor::rows_to_msgpack(&rows).unwrap();
    let two = vec![cursor.clone(), resume_cursor()];
    let raw = encode_match_envelope_raw(&rows_array, &[], &two).unwrap();
    let decoded_raw = decode_match_envelope(&raw).unwrap();
    assert_eq!(decoded_raw.resume.len(), 2);
    assert_eq!(decoded_raw.resume[0], cursor);
    assert_eq!(decoded_raw.resume[0].frontier, cursor.frontier);
    assert_eq!(decoded_raw.resume[0].depth, cursor.depth);
    assert_eq!(decoded_raw.resume[0].triple_idx, cursor.triple_idx);
    assert_eq!(decoded_raw.resume[0].source_row, cursor.source_row);
}

/// A 2-key `{rows, frontier}` envelope with no `resume` key is a typed error.
#[test]
fn envelope_without_resume_is_typed_error() {
    let rows_array =
        crate::engine::graph::pattern::executor::rows_to_msgpack(&[row(&[("a", "x")])]).unwrap();
    let frontier_bytes = zerompk::to_msgpack_vec(&Vec::<UnresolvedExpansion>::new()).unwrap();

    let mut buf = Vec::new();
    write_map_header(&mut buf, 2);
    write_kv_raw(&mut buf, MATCH_ENVELOPE_ROWS_KEY, &rows_array);
    write_kv_raw(&mut buf, MATCH_ENVELOPE_FRONTIER_KEY, &frontier_bytes);

    assert!(decode_match_envelope(&buf).is_err());
}

/// Malformed bytes (not a map) surface a typed error, never a panic.
#[test]
fn malformed_envelope_is_typed_error() {
    // A bare msgpack array (the OLD pre-envelope shape) is not a map.
    let bogus =
        crate::engine::graph::pattern::executor::rows_to_msgpack(&[row(&[("a", "x")])]).unwrap();
    let err = decode_match_envelope(&bogus);
    assert!(
        err.is_err(),
        "bare array must not decode as an envelope map"
    );
}
