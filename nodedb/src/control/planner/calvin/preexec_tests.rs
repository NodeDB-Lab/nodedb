use std::collections::HashMap;

use super::*;

fn row(id: &str, fields: &[(&str, Value)]) -> Value {
    let data: HashMap<String, Value> = fields
        .iter()
        .map(|(name, value)| ((*name).to_string(), value.clone()))
        .collect();
    Value::Object(HashMap::from([
        ("id".to_string(), Value::String(id.to_string())),
        ("data".to_string(), Value::Object(data)),
    ]))
}

fn text(s: &str) -> Value {
    Value::String(s.to_string())
}

#[test]
fn decode_empty_payload_returns_empty() {
    let scan = decode_scan(&[], RowIdentityRead::Skip).expect("decode");
    assert!(scan.surrogates.is_empty());
    assert!(scan.edges.is_empty());
    assert!(scan.identities.is_empty());
}

#[test]
fn decode_extracts_surrogates_and_edges() {
    // Two edge rows + one non-edge row. `id` is the 8-hex surrogate; an edge
    // row additionally carries `_from`/`_to` (and optionally `_type`).
    let rows = Value::Array(vec![
        row(
            "0000002a",
            &[
                ("_from", text("a")),
                ("_to", text("b")),
                ("_type", text("ROAD")),
                ("weight", Value::Float(5.0)),
            ],
        ),
        row("0000000b", &[("_from", text("c")), ("_to", text("d"))]),
        row("00000001", &[("name", text("alice"))]),
    ]);
    let scan = decode_rows(&rows, RowIdentityRead::Skip);

    // Surrogates: all three rows parse; sorted ascending.
    assert_eq!(scan.surrogates, vec![1, 11, 42]);
    assert!(scan.identities.is_empty());

    // Edges: only the two rows with BOTH _from and _to.
    assert_eq!(scan.edges.len(), 2);
    let road = scan
        .edges
        .iter()
        .find(|e| e.from == "a")
        .expect("edge a->b present");
    assert_eq!(road.to, "b");
    assert_eq!(road.label.as_deref(), Some("ROAD"));
    assert_eq!(road.surrogate, 42);
    assert_eq!(road.weight, Some(5.0));
    let untyped = scan
        .edges
        .iter()
        .find(|e| e.from == "c")
        .expect("edge c->d present");
    assert_eq!(untyped.to, "d");
    assert_eq!(untyped.label, None);
    assert_eq!(untyped.surrogate, 11);
    assert_eq!(untyped.weight, None);
}

#[test]
fn decode_row_without_both_endpoints_is_not_an_edge() {
    let rows = Value::Array(vec![row("00000005", &[("_from", text("x"))])]);
    let scan = decode_rows(&rows, RowIdentityRead::Skip);
    assert_eq!(scan.surrogates, vec![5]);
    assert!(scan.edges.is_empty());
}

#[test]
fn decode_reads_the_identity_a_delete_keys_the_node_by() {
    let rows = Value::Array(vec![
        row(
            "00000009",
            &[("sku", Value::Integer(42)), ("id", text("x"))],
        ),
        row("00000003", &[("_rowid", Value::Integer(3))]),
        row("00000007", &[]),
    ]);
    let declared = decode_rows(
        &rows,
        RowIdentityRead::Read {
            declared_primary_key: Some("sku"),
        },
    );
    assert_eq!(declared.surrogates, vec![3, 7, 9]);
    // Sorted with the surrogates: `_rowid`, then the decimal surrogate,
    // then the declared key.
    assert_eq!(declared.identities, vec!["3", "7", "42"]);

    let by_id = decode_rows(
        &rows,
        RowIdentityRead::Read {
            declared_primary_key: None,
        },
    );
    assert_eq!(by_id.identities, vec!["3", "7", "x"]);
}

#[test]
fn a_payload_that_is_not_msgpack_is_an_error() {
    assert!(decode_scan(&[0xc1], RowIdentityRead::Skip).is_err());
}

// Format-coupled coverage of the surrogate decode lives in
// `tests/executor_tests/test_ollp_verification.rs`, which exercises the
// decoder against real scan-response payloads emitted by the Data Plane.
