use super::*;
use crate::control::server::payload_merge::extract_msgpack_elements;

/// One flat row, the plain msgpack map `{"k": value}`.
fn row(value: u8) -> Vec<u8> {
    assert!(value < 0x80, "a positive fixint holds 0..=127");
    vec![0x81, 0xa1, b'k', value]
}

#[test]
fn row_arrays_merge_in_answer_order() {
    let outcome = GatherOutcome::without_reads(vec![
        encode_msgpack_array(&[row(1), row(2)]),
        Vec::new(),
        encode_msgpack_array(&[row(3)]),
    ]);
    assert_eq!(outcome.payloads().len(), 2, "empty payloads are dropped");
    let merged = outcome.merged_array().expect("merge");
    assert_eq!(
        extract_msgpack_elements(&merged).expect("extract"),
        vec![row(1), row(2), row(3)]
    );
}

/// A per-core map envelope is not an array element: the array merge
/// refuses it.
#[test]
fn a_non_array_payload_is_not_merged_as_an_element() {
    let outcome = GatherOutcome::without_reads(vec![encode_msgpack_array(&[row(1)]), row(2)]);
    assert!(matches!(
        outcome.merged_array(),
        Err(crate::Error::Codec { .. })
    ));
}

/// A routed point read answers its one row as a bare map.
#[test]
fn a_point_read_row_merges_as_one_relational_row() {
    let outcome = GatherOutcome::without_reads(vec![encode_msgpack_array(&[row(1)]), row(2)]);
    let merged = outcome.merged_rows(false).expect("rows");
    assert_eq!(
        extract_msgpack_elements(&merged).expect("extract"),
        vec![row(1), row(2)]
    );
}

/// A payload in no row shape fails the relational merge.
#[test]
fn a_scalar_payload_is_not_a_relational_row() {
    let outcome = GatherOutcome::without_reads(vec![vec![0x2a]]);
    assert!(matches!(
        outcome.merged_rows(true),
        Err(crate::Error::Codec { .. })
    ));
}

/// The per-core payloads stay as their cores wrote them.
#[test]
fn payloads_keep_each_core_shape() {
    let outcome = GatherOutcome::without_reads(vec![row(1), row(2)]);
    assert_eq!(outcome.payloads(), &[row(1), row(2)]);
}

#[test]
fn no_payload_is_an_empty_array() {
    let outcome = GatherOutcome::without_reads(vec![Vec::new()]);
    let shape = outcome.single_core_shape().expect("shape");
    assert!(
        extract_msgpack_elements(&shape)
            .expect("extract")
            .is_empty()
    );
    assert!(
        extract_msgpack_elements(&outcome.merged_array().expect("merge"))
            .expect("extract")
            .is_empty()
    );
}

/// One core's payload is the single-core shape as is, a map included.
#[test]
fn one_payload_returns_verbatim() {
    let outcome = GatherOutcome::without_reads(vec![row(7)]);
    assert_eq!(outcome.single_core_shape().expect("shape"), row(7));
}

#[test]
fn several_row_arrays_merge_into_one() {
    let outcome = GatherOutcome::without_reads(vec![
        encode_msgpack_array(&[row(1)]),
        encode_msgpack_array(&[row(2)]),
    ]);
    let shape = outcome.single_core_shape().expect("shape");
    assert_eq!(
        extract_msgpack_elements(&shape).expect("extract"),
        vec![row(1), row(2)]
    );
}

/// Two cores that each answer a map have no single-core shape.
#[test]
fn several_non_array_payloads_are_refused() {
    let outcome = GatherOutcome::without_reads(vec![row(1), row(2)]);
    assert!(matches!(
        outcome.single_core_shape(),
        Err(crate::Error::Codec { .. })
    ));
}
