use super::*;
use crate::bridge::scan_filter::{FilterOp, ScanFilter};

fn owner_policy(owner: &str) -> Vec<u8> {
    let filter = ScanFilter {
        field: "owner".into(),
        op: FilterOp::Eq,
        value: Value::String(owner.into()),
        clauses: Vec::new(),
        expr: None,
    };
    zerompk::to_msgpack_vec(&vec![filter]).expect("encode policy filter")
}

fn lines(batch: &str) -> Vec<ilp::IlpLine<'_>> {
    ilp::parse_batch(batch).expect("parse ILP").into_lines()
}

#[test]
fn an_empty_check_admits_every_line() {
    let batch = "cpu,owner=mallory value=1i\n";
    assert!(
        admit_ilp_lines(
            &RlsWriteCheck::NoPolicyApplies,
            &lines(batch),
            Some("ts"),
            0,
            1,
            "cpu",
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_ok()
    );
}

#[test]
fn a_conforming_line_is_admitted() {
    let batch = "cpu,owner=alice value=1i\n";
    assert!(
        admit_ilp_lines(
            &RlsWriteCheck::Predicate(owner_policy("alice")),
            &lines(batch),
            Some("ts"),
            0,
            1,
            "cpu",
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_ok()
    );
}

/// One violating line fails the whole batch — the lines ahead of it must
/// not become durable.
#[test]
fn one_violating_line_rejects_the_batch() {
    let batch = "cpu,owner=alice value=1i\ncpu,owner=mallory value=2i\n";
    assert!(matches!(
        admit_ilp_lines(
            &RlsWriteCheck::Predicate(owner_policy("alice")),
            &lines(batch),
            Some("ts"),
            0,
            1,
            "cpu",
            &nodedb_crs::CrsContext::builtin_only()
        ),
        Err(crate::Error::RejectedAuthz { .. })
    ));
}

/// A line with no value for the governed column cannot satisfy the
/// predicate, so it is rejected rather than admitted by omission.
#[test]
fn a_line_without_the_governed_column_is_rejected() {
    let batch = "cpu value=1i\n";
    assert!(
        admit_ilp_lines(
            &RlsWriteCheck::Predicate(owner_policy("alice")),
            &lines(batch),
            Some("ts"),
            0,
            1,
            "cpu",
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_err()
    );
}

/// A filter payload that does not deserialize denies rather than passing
/// the batch through unchecked.
#[test]
fn a_corrupt_check_denies() {
    let batch = "cpu,owner=alice value=1i\n";
    assert!(
        admit_ilp_lines(
            &RlsWriteCheck::Predicate(vec![0xFF, 0xFE]),
            &lines(batch),
            Some("ts"),
            0,
            1,
            "cpu",
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_err()
    );
}

/// A plan that reached the gate without RLS injection is denied, not
/// admitted.
#[test]
fn pending_injection_denies_the_batch() {
    let batch = "cpu,owner=alice value=1i\n";
    assert!(matches!(
        admit_ilp_lines(
            &RlsWriteCheck::PendingInjection,
            &lines(batch),
            Some("ts"),
            0,
            1,
            "cpu",
            &nodedb_crs::CrsContext::builtin_only()
        ),
        Err(crate::Error::Internal { .. })
    ));
}

/// Decided against STORED values, not submitted ones — the SQL parser
/// hands a decimal literal over as a string, normalized to a number
/// before storage, so the policy must evaluate after conversion.
#[test]
fn a_msgpack_row_is_decided_on_its_normalized_values() {
    let filter = ScanFilter {
        field: "reading".into(),
        op: FilterOp::Eq,
        value: Value::Float(1.5),
        clauses: Vec::new(),
        expr: None,
    };
    let policy = RlsWriteCheck::Predicate(
        zerompk::to_msgpack_vec(&vec![filter]).expect("encode policy filter"),
    );

    // What the planner emits for `VALUES (…, 1.5)`: the decimal arrives as
    // a string, and only the ILP conversion recovers its numeric type.
    let payload = nodedb_types::json_to_msgpack_or_empty(&serde_json::json!([{
        "reading": "1.5",
    }]));

    assert!(
        admit_msgpack_rows(
            &policy,
            MsgpackBatch {
                payload: &payload,
                measurement: "cpu",
                time_key: Some("ts"),
                default_timestamp_ms: 0,
                exact: &[],
            },
            1,
            "cpu",
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_ok(),
        "a row whose stored value satisfies the policy must be admitted"
    );
}

/// …and a row whose stored value does not satisfy it is still refused.
#[test]
fn a_violating_msgpack_row_is_still_refused_after_normalization() {
    let policy = RlsWriteCheck::Predicate(owner_policy("alice"));
    let payload = nodedb_types::json_to_msgpack_or_empty(&serde_json::json!([{
        "owner": "mallory",
        "value": 1,
    }]));
    assert!(
        admit_msgpack_rows(
            &policy,
            MsgpackBatch {
                payload: &payload,
                measurement: "cpu",
                time_key: Some("ts"),
                default_timestamp_ms: 0,
                exact: &[],
            },
            1,
            "cpu",
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_err(),
        "normalization must not turn a violating row into an admitted one"
    );
}

/// A payload that does not decode is refused rather than admitted by
/// omission.
#[test]
fn an_undecodable_msgpack_payload_is_refused() {
    assert!(
        admit_msgpack_rows(
            &RlsWriteCheck::Predicate(owner_policy("alice")),
            MsgpackBatch {
                payload: &[0xC1],
                measurement: "cpu",
                time_key: Some("ts"),
                default_timestamp_ms: 0,
                exact: &[],
            },
            1,
            "cpu",
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_err()
    );
}

/// The line's own timestamp is bound to the declared time column, in the
/// milliseconds the row is stored with.
#[test]
fn the_time_column_carries_the_line_timestamp_in_milliseconds() {
    let batch = "cpu,owner=alice value=1i 1700000000000000000\n";
    let parsed = lines(batch);
    let image = line_image(&parsed[0], Some("ts"), 7);
    let Value::Object(map) = image else {
        panic!("row image must be an object");
    };
    assert_eq!(map.get("ts"), Some(&Value::Integer(1_700_000_000_000)));
}

/// A line with no timestamp is stored with the batch's default, so that is
/// what the policy decides.
#[test]
fn a_line_without_a_timestamp_carries_the_batch_default() {
    let parsed = lines("cpu,owner=alice value=1i\n");
    let image = line_image(&parsed[0], Some("ts"), 7);
    let Value::Object(map) = image else {
        panic!("row image must be an object");
    };
    assert_eq!(map.get("ts"), Some(&Value::Integer(7)));
}
