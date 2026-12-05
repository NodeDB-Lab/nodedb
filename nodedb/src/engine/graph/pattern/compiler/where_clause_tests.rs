// SPDX-License-Identifier: BUSL-1.1

use nodedb_types::Value;

use super::super::super::ast::{ComparisonOp, WherePredicate};
use super::super::parse;

#[test]
fn parses_not_and_in_null_predicates() {
    let q = parse("MATCH (a)-[r:K]->(b) WHERE NOT (r.w = NULL AND r.x = 1) RETURN b").unwrap();
    assert_eq!(q.where_predicates.len(), 1);
    assert!(matches!(
        &q.where_predicates[0],
        WherePredicate::Not(inner)
            if matches!(
                inner.as_ref(),
                WherePredicate::And(parts)
                    if matches!(
                        parts.as_slice(),
                        [
                            WherePredicate::NullComparison {
                                binding,
                                field,
                                op: ComparisonOp::Eq
                            },
                            WherePredicate::Equals { .. }
                        ] if binding == "r" && field == "w"
                    )
            )
    ));

    let q_in = parse("MATCH (a)-[r:K]->(b) WHERE NOT (r.w IN (1, NULL, 'NULL')) RETURN b").unwrap();
    match &q_in.where_predicates[0] {
        WherePredicate::Not(inner) => match inner.as_ref() {
            WherePredicate::InList {
                binding,
                field,
                values,
                negated,
            } => {
                assert_eq!(binding, "r");
                assert_eq!(field, "w");
                assert!(!negated);
                assert_eq!(
                    values,
                    &vec![Value::Integer(1), Value::Null, Value::String("NULL".into()),]
                );
            }
            other => panic!("expected InList, got {other:?}"),
        },
        other => panic!("expected Not, got {other:?}"),
    }
}

#[test]
fn parses_is_null_and_not_in_and_quoted_null() {
    let q = parse(
        "MATCH (a)-[r:K]->(b) WHERE r.w IS NULL AND r.x NOT IN (2, NULL) AND r.tag = 'NULL' RETURN b",
    )
    .unwrap();
    assert_eq!(q.where_predicates.len(), 3);
    assert!(matches!(
        &q.where_predicates[0],
        WherePredicate::IsNull {
            binding,
            field,
            negated: false
        } if binding == "r" && field == "w"
    ));
    assert!(matches!(
        &q.where_predicates[1],
        WherePredicate::InList {
            binding,
            field,
            negated: true,
            ..
        } if binding == "r" && field == "x"
    ));
    assert!(matches!(
        &q.where_predicates[2],
        WherePredicate::Equals { value, .. } if value == "NULL"
    ));
}

#[test]
fn node_properties_inside_compound_predicates_are_detected() {
    let mixed = parse("MATCH (a)-[r:K]->(b) WHERE (a.w = NULL OR r.x = 1) RETURN a").unwrap();
    assert!(mixed.reads_node_properties());
    assert!(mixed.edge_property_vars().contains("r"));

    let edge_only =
        parse("MATCH (a)-[r:K]->(b) WHERE NOT (r.w = NULL AND r.x = 1) RETURN a, b").unwrap();
    assert!(!edge_only.reads_node_properties());
    assert!(edge_only.edge_property_vars().contains("r"));
}

#[test]
fn rejects_malformed_boolean_where_syntax() {
    for sql in [
        "MATCH (a)-[r:K]->(b) WHERE () RETURN b",
        "MATCH (a)-[r:K]->(b) WHERE NOT RETURN b",
        "MATCH (a)-[r:K]->(b) WHERE r.w IN () RETURN b",
        "MATCH (a)-[r:K]->(b) WHERE r.w IN (1, ) RETURN b",
        "MATCH (a)-[r:K]->(b) WHERE r.w IS NULL extra RETURN b",
        "MATCH (a)-[r:K]->(b) WHERE r.w = ) RETURN b",
    ] {
        assert!(parse(sql).is_err(), "expected error for: {sql}");
    }
}

#[test]
fn parses_id_predicates_inside_boolean_and_3vl_forms() {
    let q_not = parse("MATCH (a)-[r:K]->(b) WHERE NOT (id(r) = 'p1') RETURN id(r)").unwrap();
    assert!(matches!(
        q_not.where_predicates.as_slice(),
        [WherePredicate::Not(inner)]
            if matches!(
                inner.as_ref(),
                WherePredicate::Id {
                    binding,
                    op: ComparisonOp::Eq,
                    value,
                    rhs_is_id: false,
                } if binding == "r" && value == "p1"
            )
    ));

    let q_neq = parse("MATCH (a)-[r:K]->(b) WHERE id(r) != 'p1' RETURN b").unwrap();
    assert!(matches!(
        q_neq.where_predicates.as_slice(),
        [WherePredicate::Id {
            binding,
            op: ComparisonOp::Neq,
            value,
            rhs_is_id: false,
        }] if binding == "r" && value == "p1"
    ));

    let q_null = parse(
        "MATCH (a)-[r:K]->(b) WHERE id(r) = NULL AND id(r) IS NOT NULL AND id(r) IN ('p1', NULL) \
         RETURN b",
    )
    .unwrap();
    assert!(matches!(
        q_null.where_predicates.as_slice(),
        [
            WherePredicate::IdNullComparison {
                binding: b1,
                op: ComparisonOp::Eq,
            },
            WherePredicate::IdIsNull {
                binding: b2,
                negated: true,
            },
            WherePredicate::IdInList {
                binding: b3,
                values,
                negated: false,
            },
        ] if b1 == "r"
            && b2 == "r"
            && b3 == "r"
            && values == &[Value::String("p1".into()), Value::Null]
    ));

    let varlen_not = parse("MATCH (a)-[r:K*1..3]->(b) WHERE NOT (id(r) = 'p1') RETURN b")
        .expect_err("nested id(r) still rejects variable-length relationship");
    assert!(
        varlen_not.to_string().contains("variable-length"),
        "{varlen_not}"
    );
}
