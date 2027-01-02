use std::collections::HashMap;

use nodedb_physical::physical_plan::{DeclaredColumn, UpdateValue};
use nodedb_query::SqlExpr;
use nodedb_types::Value;

use super::merge_kv_conflict_body;

fn map_body(fields: &[(&str, i64)]) -> Vec<u8> {
    let map: HashMap<String, Value> = fields
        .iter()
        .map(|(k, v)| (k.to_string(), Value::Integer(*v)))
        .collect();
    nodedb_types::value_to_msgpack(&Value::Object(map)).expect("encode body")
}

fn literal(v: Value) -> UpdateValue {
    UpdateValue::Literal(nodedb_types::value_to_msgpack(&v).expect("encode literal"))
}

/// `SET value = EXCLUDED.value`, the bare-form overwrite.
fn set_value_from_excluded() -> Vec<(String, UpdateValue)> {
    vec![(
        "value".to_string(),
        UpdateValue::Expr(SqlExpr::ExcludedColumn("value".to_string())),
    )]
}

#[test]
fn raw_body_overwritten_from_excluded_stays_raw() {
    let merged = merge_kv_conflict_body(
        Some(b"first".as_slice()),
        b"second-longer-value",
        &set_value_from_excluded(),
        &[],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("merge");
    assert_eq!(merged, b"second-longer-value".to_vec());
}

#[test]
fn raw_single_byte_body_keeps_its_shape() {
    // 0x31 is a msgpack fixint; the merge must still treat it as the
    // string "1" and write back "2" as one raw byte.
    let merged = merge_kv_conflict_body(
        Some(b"1".as_slice()),
        b"2",
        &set_value_from_excluded(),
        &[],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("merge");
    assert_eq!(merged, b"2".to_vec());
}

#[test]
fn raw_body_with_literal_value_assignment_stays_raw() {
    let updates = vec![("value".to_string(), literal(Value::String("lit".into())))];
    let merged = merge_kv_conflict_body(
        Some(b"first".as_slice()),
        b"ignored",
        &updates,
        &[],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("merge");
    assert_eq!(merged, b"lit".to_vec());
}

#[test]
fn raw_body_refuses_a_typed_column_assignment() {
    let updates = vec![("n".to_string(), literal(Value::Integer(1)))];
    let err = merge_kv_conflict_body(
        Some(b"first".as_slice()),
        b"second",
        &updates,
        &[],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect_err("a raw row cannot grow a typed column");
    assert!(
        matches!(err, crate::Error::BadRequest { .. }),
        "got {err:?}"
    );
    assert!(err.to_string().contains("cannot set n"), "{err}");
}

#[test]
fn map_body_merges_and_stays_a_map() {
    let updates = vec![("mana".to_string(), literal(Value::Integer(5)))];
    let merged = merge_kv_conflict_body(
        Some(map_body(&[("hp", 10)]).as_slice()),
        &map_body(&[("hp", 1)]),
        &updates,
        &[],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("merge");
    let row = nodedb_types::value_from_msgpack(&merged).expect("map body");
    assert_eq!(row.get("hp"), Some(&Value::Integer(10)));
    assert_eq!(row.get("mana"), Some(&Value::Integer(5)));
}

#[test]
fn map_body_reads_excluded_columns() {
    let updates = vec![(
        "hp".to_string(),
        UpdateValue::Expr(SqlExpr::ExcludedColumn("hp".to_string())),
    )];
    let merged = merge_kv_conflict_body(
        Some(map_body(&[("hp", 10)]).as_slice()),
        &map_body(&[("hp", 1)]),
        &updates,
        &[],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("merge");
    let row = nodedb_types::value_from_msgpack(&merged).expect("map body");
    assert_eq!(row.get("hp"), Some(&Value::Integer(1)));
}

/// A computed assignment past a declared `SMALLINT` is refused, and the
/// insert branch re-types the incoming row.
#[test]
fn declared_columns_are_retyped_in_both_branches() {
    let declared = [DeclaredColumn::from_declared("hp", "SMALLINT").expect("smallint")];
    let updates = vec![(
        "hp".to_string(),
        UpdateValue::Expr(SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Column("hp".to_string())),
            op: nodedb_query::BinaryOp::Add,
            right: Box::new(SqlExpr::Literal(Value::Integer(39999))),
        }),
    )];
    let err = merge_kv_conflict_body(
        Some(map_body(&[("hp", 10)]).as_slice()),
        &map_body(&[("hp", 1)]),
        &updates,
        &declared,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect_err("39999 + 10 is past smallint");
    assert!(
        matches!(err, crate::Error::NumericValueOutOfRange { .. }),
        "{err:?}"
    );

    let err = merge_kv_conflict_body(
        None,
        &map_body(&[("hp", 40000)]),
        &updates,
        &declared,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect_err("the insert row is past smallint");
    assert!(
        matches!(err, crate::Error::NumericValueOutOfRange { .. }),
        "{err:?}"
    );
}

/// Plain-msgpack `EXCLUDED` duration columns coerce to `Value::Duration` before
/// `ON CONFLICT DO UPDATE` expressions evaluate, so `ts + EXCLUDED.dur` and
/// `dur + EXCLUDED.dur` produce typed results instead of `NULL`.
#[test]
fn excluded_duration_coerces_before_conflict_expressions() {
    use nodedb_types::columnar::{ColumnDef, ColumnType};
    use nodedb_types::{NdbDateTime, NdbDuration};

    let declared = [
        DeclaredColumn::from_column_def(&ColumnDef::nullable("ts", ColumnType::Timestamp))
            .expect("ts"),
        DeclaredColumn::from_column_def(&ColumnDef::nullable("dur", ColumnType::Duration))
            .expect("dur"),
    ];
    let ts0 = NdbDateTime::parse("2024-01-01T02:00:00").expect("ts0");
    let existing_row = Value::Object(HashMap::from([
        ("ts".to_string(), Value::NaiveDateTime(ts0)),
        (
            "dur".to_string(),
            Value::Duration(NdbDuration::from_micros(30 * 60 * 1_000_000)),
        ),
    ]));
    let existing = zerompk::to_msgpack_vec(&existing_row).expect("encode existing");
    // Incoming row in plain msgpack, as SQL `kv_entry_value` writes it:
    // `dur` is interval text until coerced against `declared`.
    let incoming_row = Value::Object(HashMap::from([(
        "dur".to_string(),
        Value::String("00:45:00".into()),
    )]));
    let incoming = nodedb_types::value_to_msgpack(&incoming_row).expect("encode incoming");
    let updates = vec![
        (
            "ts".to_string(),
            UpdateValue::Expr(SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column("ts".to_string())),
                op: nodedb_query::BinaryOp::Add,
                right: Box::new(SqlExpr::ExcludedColumn("dur".to_string())),
            }),
        ),
        (
            "dur".to_string(),
            UpdateValue::Expr(SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column("dur".to_string())),
                op: nodedb_query::BinaryOp::Add,
                right: Box::new(SqlExpr::ExcludedColumn("dur".to_string())),
            }),
        ),
    ];

    let merged = merge_kv_conflict_body(
        Some(&existing),
        &incoming,
        &updates,
        &declared,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("merge");
    let (decoded, _) = nodedb_query::msgpack_scan::kv_body_to_row(&merged).expect("decode merged");
    assert_eq!(
        decoded.get("ts"),
        Some(&Value::NaiveDateTime(
            NdbDateTime::parse("2024-01-01T02:45:00").expect("ts1")
        ))
    );
    assert_eq!(
        decoded.get("dur"),
        Some(&Value::Duration(NdbDuration::from_micros(
            75 * 60 * 1_000_000
        )))
    );
}
