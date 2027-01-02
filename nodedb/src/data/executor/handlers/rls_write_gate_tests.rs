use super::*;
use serde_json::json;

fn owner_policy(value: &str) -> Vec<u8> {
    let filter = ScanFilter {
        field: "owner".into(),
        op: crate::bridge::scan_filter::FilterOp::Eq,
        value: nodedb_types::Value::String(value.into()),
        clauses: Vec::new(),
        expr: None,
    };
    zerompk::to_msgpack_vec(&vec![filter]).expect("encode policy filter")
}

#[test]
fn no_policy_applies_admits_every_row() {
    assert!(
        admit_document_value(
            &RlsWriteCheck::NoPolicyApplies,
            &nodedb_types::Value::from(json!({"owner": "mallory"})),
            1,
            "orders",
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_ok()
    );
}

#[test]
fn pending_injection_is_denied() {
    assert!(matches!(
        admit_document_value(
            &RlsWriteCheck::PendingInjection,
            &nodedb_types::Value::from(json!({"owner": "mallory"})),
            1,
            "orders",
            &nodedb_crs::CrsContext::builtin_only()
        ),
        Err(crate::Error::Internal { .. })
    ));
}

#[test]
fn a_conforming_row_is_admitted() {
    assert!(
        admit_document_value(
            &RlsWriteCheck::Predicate(owner_policy("alice")),
            &nodedb_types::Value::from(json!({"owner": "alice"})),
            1,
            "orders",
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_ok()
    );
}

#[test]
fn a_violating_row_is_rejected() {
    assert!(matches!(
        admit_document_value(
            &RlsWriteCheck::Predicate(owner_policy("alice")),
            &nodedb_types::Value::from(json!({"owner": "bob"})),
            1,
            "orders",
            &nodedb_crs::CrsContext::builtin_only()
        ),
        Err(crate::Error::RejectedAuthz { .. })
    ));
}

/// A row missing the governed column cannot satisfy the predicate, so it is
/// rejected rather than admitted by omission.
#[test]
fn a_row_without_the_governed_column_is_rejected() {
    assert!(
        admit_document_value(
            &RlsWriteCheck::Predicate(owner_policy("alice")),
            &nodedb_types::Value::from(json!({"note": "x"})),
            1,
            "orders",
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_err()
    );
}

#[test]
fn an_empty_check_admits_an_edge_with_no_properties() {
    assert!(
        admit_edge_properties(
            &RlsWriteCheck::NoPolicyApplies,
            None,
            1,
            "knows",
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_ok()
    );
}

/// Edge properties as stored: a native tagged object. A JSON value that
/// is not an object stores as its own native value, which no gate
/// accepts as a property object.
fn edge_properties(value: serde_json::Value) -> Vec<u8> {
    match nodedb_types::Value::from(value) {
        nodedb_types::Value::Object(fields) => {
            nodedb_graph::encode_edge_properties(fields).expect("encode properties")
        }
        other => zerompk::to_msgpack_vec(&other).expect("encode value"),
    }
}

#[test]
fn a_conforming_edge_property_object_is_admitted() {
    assert!(
        admit_edge_properties(
            &RlsWriteCheck::Predicate(owner_policy("alice")),
            Some(&edge_properties(json!({"owner": "alice"}))),
            1,
            "knows",
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_ok()
    );
}

#[test]
fn a_violating_edge_property_object_is_rejected() {
    assert!(
        admit_edge_properties(
            &RlsWriteCheck::Predicate(owner_policy("alice")),
            Some(&edge_properties(json!({"owner": "bob"}))),
            1,
            "knows",
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_err()
    );
}

/// Put and delete decide one image with one verdict. On a plain map the
/// binary evaluator also resolves `owner` to a qualified `e.owner` key. A
/// native tagged object, the form an edge write stores, is decided on its
/// typed values, so a Decimal beside `owner` changes nothing.
#[test]
fn edge_put_and_delete_share_one_verdict() {
    let policy = owner_policy("alice");
    let check = RlsWriteCheck::Predicate(policy.clone());
    let plain = |json: serde_json::Value| {
        nodedb_types::json_msgpack::json_to_msgpack(&json).expect("encode plain properties")
    };
    let native = |owner: &str| {
        nodedb_graph::encode_edge_properties(std::collections::HashMap::from([
            (
                "owner".to_string(),
                nodedb_types::Value::String(owner.into()),
            ),
            (
                "price".to_string(),
                nodedb_types::Value::Decimal("12.50".parse().expect("decimal")),
            ),
        ]))
        .expect("encode native properties")
    };
    for (what, bytes, admitted) in [
        (
            "plain e.owner alice",
            plain(json!({"e.owner": "alice"})),
            true,
        ),
        ("plain owner alice", plain(json!({"owner": "alice"})), true),
        ("plain owner bob", plain(json!({"owner": "bob"})), false),
        ("plain e.owner bob", plain(json!({"e.owner": "bob"})), false),
        ("plain note", plain(json!({"note": "x"})), false),
        ("native owner alice", native("alice"), true),
        ("native owner bob", native("bob"), false),
        ("native note", edge_properties(json!({"note": "x"})), false),
    ] {
        let put = crate::control::security::rls::admit_compiled_write_image(
            &policy,
            &bytes,
            1,
            "knows",
            &nodedb_crs::CrsContext::builtin_only(),
        );
        let delete = admit_edge_properties(
            &check,
            Some(&bytes),
            1,
            "knows",
            &nodedb_crs::CrsContext::builtin_only(),
        );
        assert_eq!(put.is_ok(), admitted, "put {what}");
        assert_eq!(delete.is_ok(), admitted, "delete {what}");
    }
}

/// JSON text is not the stored encoding, so it carries no decodable map.
#[test]
fn json_text_properties_are_not_a_property_map() {
    assert!(
        admit_edge_properties(
            &RlsWriteCheck::Predicate(owner_policy("alice")),
            Some(br#"{"owner":"alice"}"#),
            1,
            "knows",
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_err()
    );
}

/// An edge with no live version, an empty `PROPERTIES` clause, or a body
/// that is not a map gives the predicate nothing to test, so each denies
/// rather than being admitted by omission.
#[test]
fn an_edge_without_a_decodable_property_object_is_rejected() {
    let policy = RlsWriteCheck::Predicate(owner_policy("alice"));
    assert!(
        admit_edge_properties(
            &policy,
            None,
            1,
            "knows",
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_err()
    );
    assert!(
        admit_edge_properties(
            &policy,
            Some(b""),
            1,
            "knows",
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_err()
    );
    assert!(
        admit_edge_properties(
            &policy,
            Some(&edge_properties(json!([1, 2]))),
            1,
            "knows",
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_err()
    );
}

/// A filter payload that does not deserialize denies rather than passing
/// the row through unchecked.
#[test]
fn a_corrupt_check_denies() {
    assert!(
        admit_document_value(
            &RlsWriteCheck::Predicate(vec![0xFF, 0xFE]),
            &nodedb_types::Value::from(json!({"owner": "alice"})),
            1,
            "orders",
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_err()
    );
}
