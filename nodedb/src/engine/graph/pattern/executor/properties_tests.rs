use nodedb_query::truth::Edge;

use super::*;

#[test]
fn compare_orders_typed_values() {
    let price = Value::Decimal("12.50".parse().expect("decimal"));
    assert_eq!(
        compare_truth(ComparisonOp::Gt, &price, &Value::Integer(12)),
        Truth::True
    );
    assert_eq!(
        compare_truth(ComparisonOp::Lt, &price, &Value::Float(13.0)),
        Truth::True
    );
    assert_eq!(
        compare_truth(ComparisonOp::Eq, &price, &Value::Float(12.5)),
        Truth::True
    );
    assert_eq!(
        compare_truth(ComparisonOp::Gt, &price, &Value::Integer(13)),
        Truth::False
    );
    assert_eq!(
        compare_truth(ComparisonOp::Neq, &price, &Value::Integer(12)),
        Truth::True
    );
    assert_eq!(
        compare_truth(ComparisonOp::Eq, &Value::Null, &Value::Integer(12)),
        Truth::Unknown
    );
    assert_eq!(
        compare_truth(ComparisonOp::Neq, &Value::Null, &Value::Integer(12)),
        Truth::Unknown
    );
}

/// An incomparable pair is Unknown under every operator, its negation included.
#[test]
fn an_incomparable_pair_holds_under_no_operator() {
    let pairs = [
        (Value::String("abc".into()), Value::Integer(5)),
        (Value::Bool(true), Value::Integer(1)),
    ];
    for (stored, expected) in pairs {
        for op in [
            ComparisonOp::Eq,
            ComparisonOp::Neq,
            ComparisonOp::Lt,
            ComparisonOp::Lte,
            ComparisonOp::Gt,
            ComparisonOp::Gte,
        ] {
            let t = compare_truth(op, &stored, &expected);
            assert_eq!(t, Truth::Unknown, "{stored:?} {op:?} {expected:?}");
            assert!(!Edge::Filter.admits(t), "{stored:?} {op:?} {expected:?}");
        }
    }
}
