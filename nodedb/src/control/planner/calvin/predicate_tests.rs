use super::*;

#[test]
fn same_shape_different_literal_same_hash() {
    let h1 = predicate_class("WHERE balance > 1000", "accounts");
    let h2 = predicate_class("WHERE balance > 9999", "accounts");
    assert_eq!(h1, h2);
}

#[test]
fn different_field_different_hash() {
    let h1 = predicate_class("WHERE balance > 1000", "accounts");
    let h2 = predicate_class("WHERE age > 1000", "accounts");
    assert_ne!(h1, h2);
}

#[test]
fn different_collection_different_hash() {
    let h1 = predicate_class("WHERE x > 1", "col_a");
    let h2 = predicate_class("WHERE x > 1", "col_b");
    assert_ne!(h1, h2);
}

#[test]
fn string_literals_normalized() {
    let h1 = predicate_class("WHERE name = 'alice'", "users");
    let h2 = predicate_class("WHERE name = 'bob'", "users");
    assert_eq!(h1, h2);
}

#[test]
fn float_literals_normalized() {
    let h1 = predicate_class("WHERE score > 1.5", "items");
    let h2 = predicate_class("WHERE score > 9.9", "items");
    assert_eq!(h1, h2);
}

// ── predicate_class_for_filters tests ────────────────────────────────────

fn encode_filters(filters: &[ScanFilter]) -> Vec<u8> {
    zerompk::to_msgpack_vec(&filters.to_vec()).expect("encode filters")
}

#[test]
fn for_filters_same_shape_different_integer_literals_same_class() {
    let f1 = vec![ScanFilter {
        field: "balance".into(),
        op: FilterOp::Gt,
        value: Value::Integer(1000),
        clauses: Vec::new(),
        expr: None,
    }];
    let f2 = vec![ScanFilter {
        field: "balance".into(),
        op: FilterOp::Gt,
        value: Value::Integer(9999),
        clauses: Vec::new(),
        expr: None,
    }];
    let h1 = predicate_class_for_filters(&encode_filters(&f1), "accounts");
    let h2 = predicate_class_for_filters(&encode_filters(&f2), "accounts");
    assert_eq!(
        h1, h2,
        "same shape, different integer literals must be same class"
    );
}

#[test]
fn for_filters_same_shape_different_string_literals_same_class() {
    let f1 = vec![ScanFilter {
        field: "name".into(),
        op: FilterOp::Eq,
        value: Value::String("alice".into()),
        clauses: Vec::new(),
        expr: None,
    }];
    let f2 = vec![ScanFilter {
        field: "name".into(),
        op: FilterOp::Eq,
        value: Value::String("bob".into()),
        clauses: Vec::new(),
        expr: None,
    }];
    let h1 = predicate_class_for_filters(&encode_filters(&f1), "users");
    let h2 = predicate_class_for_filters(&encode_filters(&f2), "users");
    assert_eq!(
        h1, h2,
        "same shape, different string literals must be same class"
    );
}

#[test]
fn for_filters_different_field_different_class() {
    let f1 = vec![ScanFilter {
        field: "balance".into(),
        op: FilterOp::Gt,
        value: Value::Integer(100),
        clauses: Vec::new(),
        expr: None,
    }];
    let f2 = vec![ScanFilter {
        field: "age".into(),
        op: FilterOp::Gt,
        value: Value::Integer(100),
        clauses: Vec::new(),
        expr: None,
    }];
    let h1 = predicate_class_for_filters(&encode_filters(&f1), "accounts");
    let h2 = predicate_class_for_filters(&encode_filters(&f2), "accounts");
    assert_ne!(h1, h2, "different field must produce different class");
}

#[test]
fn for_filters_different_op_different_class() {
    let f1 = vec![ScanFilter {
        field: "score".into(),
        op: FilterOp::Gt,
        value: Value::Integer(5),
        clauses: Vec::new(),
        expr: None,
    }];
    let f2 = vec![ScanFilter {
        field: "score".into(),
        op: FilterOp::Lt,
        value: Value::Integer(5),
        clauses: Vec::new(),
        expr: None,
    }];
    let h1 = predicate_class_for_filters(&encode_filters(&f1), "items");
    let h2 = predicate_class_for_filters(&encode_filters(&f2), "items");
    assert_ne!(h1, h2, "different op must produce different class");
}

#[test]
fn for_filters_different_collection_different_class() {
    let filters = vec![ScanFilter {
        field: "x".into(),
        op: FilterOp::Eq,
        value: Value::Integer(1),
        clauses: Vec::new(),
        expr: None,
    }];
    let bytes = encode_filters(&filters);
    let h1 = predicate_class_for_filters(&bytes, "col_a");
    let h2 = predicate_class_for_filters(&bytes, "col_b");
    assert_ne!(h1, h2, "different collection must produce different class");
}

#[test]
fn for_filters_or_filter_stable_hash() {
    let or_filter = vec![ScanFilter {
        field: String::new(),
        op: FilterOp::Or,
        value: Value::Null,
        clauses: vec![
            vec![ScanFilter {
                field: "status".into(),
                op: FilterOp::Eq,
                value: Value::String("active".into()),
                clauses: Vec::new(),
                expr: None,
            }],
            vec![ScanFilter {
                field: "status".into(),
                op: FilterOp::Eq,
                value: Value::String("pending".into()),
                clauses: Vec::new(),
                expr: None,
            }],
        ],
        expr: None,
    }];
    let bytes = encode_filters(&or_filter);
    let h1 = predicate_class_for_filters(&bytes, "orders");
    let h2 = predicate_class_for_filters(&bytes, "orders");
    assert_eq!(
        h1, h2,
        "OR filter must produce stable hash across two calls"
    );
}

#[test]
fn for_filters_empty_bytes_degraded_fallback_stable() {
    // Garbage bytes → decode error → degraded fallback; must not panic and
    // must produce the same result on repeated calls.
    let h1 = predicate_class_for_filters(b"not valid msgpack", "col");
    let h2 = predicate_class_for_filters(b"not valid msgpack", "col");
    assert_eq!(h1, h2, "degraded fallback must be deterministic");
}
