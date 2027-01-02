use super::*;
use crate::bridge::scan_filter::FilterOp;
use serde_json::json;

fn make_rls_bytes(field: &str, op: FilterOp, value: nodedb_types::Value) -> Vec<u8> {
    let filter = ScanFilter {
        field: field.into(),
        op,
        value,
        clauses: Vec::new(),
        expr: None,
    };
    zerompk::to_msgpack_vec(&vec![filter]).unwrap()
}

#[test]
fn empty_filters_allow() {
    let doc = Value::from(json!({"anything": "goes"}));
    assert!(rls_check_value(
        &[],
        &doc,
        &nodedb_crs::CrsContext::builtin_only()
    ));
}

#[test]
fn matching_filter_allows() {
    let rls = make_rls_bytes(
        "user_id",
        FilterOp::Eq,
        nodedb_types::Value::String("42".into()),
    );
    let doc = Value::from(json!({"user_id": "42", "name": "alice"}));
    assert!(rls_check_value(
        &rls,
        &doc,
        &nodedb_crs::CrsContext::builtin_only()
    ));
}

#[test]
fn non_matching_filter_denies() {
    let rls = make_rls_bytes(
        "user_id",
        FilterOp::Eq,
        nodedb_types::Value::String("42".into()),
    );
    let doc = Value::from(json!({"user_id": "99", "name": "bob"}));
    assert!(!rls_check_value(
        &rls,
        &doc,
        &nodedb_crs::CrsContext::builtin_only()
    ));
}

#[test]
fn missing_field_denies() {
    let rls = make_rls_bytes(
        "user_id",
        FilterOp::Eq,
        nodedb_types::Value::String("42".into()),
    );
    let doc = Value::from(json!({"name": "alice"}));
    assert!(!rls_check_value(
        &rls,
        &doc,
        &nodedb_crs::CrsContext::builtin_only()
    ));
}

#[test]
fn typed_documents_evaluate_the_same_filters() {
    let rls = make_rls_bytes(
        "user_id",
        FilterOp::Eq,
        nodedb_types::Value::String("42".into()),
    );
    let ok = Value::from(json!({"user_id": "42"}));
    let bad = Value::from(json!({"user_id": "99"}));
    assert!(rls_check_value(
        &rls,
        &ok,
        &nodedb_crs::CrsContext::builtin_only()
    ));
    assert!(!rls_check_value(
        &rls,
        &bad,
        &nodedb_crs::CrsContext::builtin_only()
    ));
    assert!(rls_check_value(
        &[],
        &bad,
        &nodedb_crs::CrsContext::builtin_only()
    ));
}

#[test]
fn corrupt_filters_deny() {
    let corrupt = vec![0xFF, 0xFE, 0xFD];
    let doc = Value::from(json!({"user_id": "42"}));
    assert!(!rls_check_value(
        &corrupt,
        &doc,
        &nodedb_crs::CrsContext::builtin_only()
    ));
}

#[test]
fn multiple_filters_all_must_pass() {
    let filters = vec![
        ScanFilter {
            field: "user_id".into(),
            op: crate::bridge::scan_filter::FilterOp::Eq,
            value: nodedb_types::Value::String("42".into()),
            clauses: Vec::new(),
            expr: None,
        },
        ScanFilter {
            field: "status".into(),
            op: crate::bridge::scan_filter::FilterOp::Eq,
            value: nodedb_types::Value::String("active".into()),
            clauses: Vec::new(),
            expr: None,
        },
    ];
    let rls = zerompk::to_msgpack_vec(&filters).unwrap();

    let doc_ok = Value::from(json!({"user_id": "42", "status": "active"}));
    assert!(rls_check_value(
        &rls,
        &doc_ok,
        &nodedb_crs::CrsContext::builtin_only()
    ));

    let doc_bad = Value::from(json!({"user_id": "42", "status": "banned"}));
    assert!(!rls_check_value(
        &rls,
        &doc_bad,
        &nodedb_crs::CrsContext::builtin_only()
    ));
}
#[test]
fn native_read_policy_keeps_exact_decimal_fields() {
    let amount = Value::Decimal("9007199254740993.0001".parse().expect("decimal"));
    let filters = make_rls_bytes("amount", FilterOp::Eq, amount.clone());
    let doc = Value::Object([("amount".into(), amount)].into_iter().collect());
    let bytes = zerompk::to_msgpack_vec(&doc).expect("native body");
    let crs = nodedb_crs::CrsContext::builtin_only();
    assert!(rls_check_value(&filters, &doc, &crs));
    assert!(rls_check_msgpack_bytes(&filters, &bytes, &crs));
    let different = Value::Object(
        [(
            "amount".into(),
            Value::Decimal("9007199254740993.0002".parse().expect("decimal")),
        )]
        .into_iter()
        .collect(),
    );
    assert!(!rls_check_value(&filters, &different, &crs));
    assert!(!rls_check_msgpack_bytes(&filters, &[0x92, 0x01], &crs));
    assert!(!rls_check_value(&[0xff], &doc, &crs));
}
