use std::collections::HashMap;

use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

use super::*;

fn strict_not_null_schema(bitemporal: bool) -> StrictSchema {
    let cols = vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("required_val", ColumnType::Int64),
    ];
    if bitemporal {
        StrictSchema::new_bitemporal(cols).expect("bitemporal schema")
    } else {
        StrictSchema::new(cols).expect("strict schema")
    }
}

#[test]
fn null_or_missing_on_not_null_returns_rejected_constraint_23502() {
    let schema = strict_not_null_schema(false);
    let missing = Value::Object(HashMap::from([("id".into(), Value::Integer(1))]));
    let null_val = Value::Object(HashMap::from([
        ("id".into(), Value::Integer(1)),
        ("required_val".into(), Value::Null),
    ]));

    for row in [missing, null_val] {
        let err = value_to_binary_tuple(&row, &schema, "items").unwrap_err();
        assert!(
            matches!(
                err,
                crate::Error::RejectedConstraint {
                    ref constraint,
                    ..
                } if constraint == "not_null"
            ),
            "got {err:?}"
        );
        assert_eq!(
            crate::control::server::pgwire::types::error_to_sqlstate(&err).1,
            "23502"
        );
    }
}

#[test]
fn bitemporal_null_on_not_null_returns_rejected_constraint_23502() {
    let schema = strict_not_null_schema(true);
    let row = Value::Object(HashMap::from([
        ("id".into(), Value::Integer(1)),
        ("required_val".into(), Value::Null),
    ]));
    let err = value_to_binary_tuple_bitemporal(&row, &schema, 1, 0, i64::MAX, "items").unwrap_err();
    assert!(
        matches!(
            err,
            crate::Error::RejectedConstraint {
                ref constraint,
                ..
            } if constraint == "not_null"
        ),
        "got {err:?}"
    );
    assert_eq!(
        crate::control::server::pgwire::types::error_to_sqlstate(&err).1,
        "23502"
    );
}
