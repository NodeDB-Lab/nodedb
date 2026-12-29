use std::collections::HashMap;

use super::*;

fn column_type(schema: &ColumnarSchema, name: &str) -> ColumnType {
    schema
        .columns
        .iter()
        .find(|c| c.name == name)
        .map(|c| c.column_type)
        .expect("column inferred")
}

#[test]
fn field_coercion_matches_strict_for_every_column_type() {
    let coerce =
        |v: Value, t: ColumnType| ndb_field_to_value(Some(&v), &ColumnDef::nullable("c", t));

    assert_eq!(
        coerce(Value::Integer(5), ColumnType::String).expect("string"),
        Value::String("5".into())
    );
    assert_eq!(
        coerce(Value::String("7".into()), ColumnType::Int64).expect("int"),
        Value::Integer(7)
    );
    assert!(matches!(
        coerce(Value::Float(1.5), ColumnType::Int64),
        Err(crate::Error::DatatypeMismatch { ref detail }) if detail.contains("'c'")
    ));
    assert!(matches!(
        coerce(Value::Integer(1), ColumnType::Geometry),
        Err(crate::Error::DatatypeMismatch { .. })
    ));
    assert_eq!(
        coerce(
            Value::Array(vec![Value::Float(0.5), Value::Float(1.25)]),
            ColumnType::Vector(2)
        )
        .expect("vector"),
        Value::Bytes(
            [0.5f32, 1.25f32]
                .iter()
                .flat_map(|f| f.to_le_bytes())
                .collect()
        )
    );
    assert!(matches!(
        coerce(Value::Array(vec![Value::Float(0.5)]), ColumnType::Vector(2)),
        Err(crate::Error::DataException { .. })
    ));
    assert_eq!(
        coerce(Value::Integer(9), ColumnType::SystemTimestamp).expect("system ts"),
        Value::Integer(9)
    );
    assert_eq!(
        ndb_field_to_value(None, &ColumnDef::nullable("c", ColumnType::Int64)).expect("absent"),
        Value::Null
    );
}

/// A columnar `SMALLINT` or `REAL` column refuses a value past its
/// declared width, on a new row and on an UPDATE post-image alike.
#[test]
fn declared_width_is_enforced_on_insert_and_update_post_images() {
    let small = ColumnDef::nullable("v", ColumnType::Int64).with_declared_width("SMALLINT");
    let real = ColumnDef::nullable("r", ColumnType::Float64).with_declared_width("REAL");
    for (value, column) in [(Value::Integer(40000), &small), (Value::Float(1e39), &real)] {
        let err = ndb_field_to_value(Some(&value), column).expect_err("past the width");
        assert!(
            matches!(err, crate::Error::NumericValueOutOfRange { .. }),
            "{value:?}: {err:?}"
        );
    }

    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        small.clone(),
        real.clone(),
    ])
    .expect("valid schema");
    // A computed `SET v = v + 39999` over a stored `1`.
    let mut post_image = vec![Value::Integer(1), Value::Integer(40000), Value::Float(1.5)];
    let err = coerce_columnar_row(&schema, &mut post_image).expect_err("past smallint");
    assert!(
        matches!(err, crate::Error::NumericValueOutOfRange { .. }),
        "{err:?}"
    );

    let mut fits = vec![Value::Integer(1), Value::Integer(32767), Value::Integer(2)];
    coerce_columnar_row(&schema, &mut fits).expect("fits");
    assert_eq!(
        fits,
        vec![Value::Integer(1), Value::Integer(32767), Value::Float(2.0)]
    );
}

/// Every value `ndb_field_to_value` yields is a value the memtable holds.
#[test]
fn coerced_fields_append_to_the_memtable() {
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("s", ColumnType::String),
        ColumnDef::required("u", ColumnType::Uuid),
        ColumnDef::required("v", ColumnType::Vector(2)),
        ColumnDef::required("d", ColumnType::Duration),
        ColumnDef::required("b", ColumnType::Bytes),
    ])
    .expect("valid schema");
    let input = [
        Value::Integer(5),
        Value::String("67e55044-10b1-426f-9247-bb680e5fe0c8".into()),
        Value::Array(vec![Value::Float(0.5), Value::Float(1.25)]),
        Value::Duration(nodedb_types::NdbDuration::from_micros(10)),
        Value::String("AQI=".into()),
    ];
    let row: Vec<Value> = schema
        .columns
        .iter()
        .zip(input.iter())
        .map(|(col, v)| ndb_field_to_value(Some(v), col))
        .collect::<crate::Result<_>>()
        .expect("coerce");
    let mut mt = nodedb_columnar::ColumnarMemtable::new(&schema);
    mt.append_row(&row).expect("append");
    assert_eq!(
        mt.get_row(0).expect("read"),
        Some(vec![
            Value::String("5".into()),
            Value::Uuid("67e55044-10b1-426f-9247-bb680e5fe0c8".into()),
            Value::Array(vec![Value::Float(0.5), Value::Float(1.25)]),
            Value::Duration(nodedb_types::NdbDuration::from_micros(10)),
            Value::Bytes(vec![1, 2]),
        ])
    );
}

#[test]
fn nested_and_geometry_fields_infer_columns_that_hold_them() {
    let row = Value::Object(HashMap::from([
        ("id".to_string(), Value::String("a".into())),
        (
            "geom".to_string(),
            Value::Geometry(nodedb_types::geometry::SridGeometry::wgs84(
                nodedb_types::geometry::Geometry::point(1.0, 2.0),
            )),
        ),
        (
            "emb".to_string(),
            Value::Array(vec![Value::Float(0.5), Value::Float(1.5)]),
        ),
        ("meta".to_string(), Value::Object(HashMap::new())),
        ("raw".to_string(), Value::Bytes(vec![1, 2])),
    ]));
    let schema = infer_schema_from_value(&row);
    assert_eq!(column_type(&schema, "id"), ColumnType::String);
    assert_eq!(column_type(&schema, "geom"), ColumnType::Geometry);
    assert_eq!(column_type(&schema, "emb"), ColumnType::Json);
    assert_eq!(column_type(&schema, "meta"), ColumnType::Json);
    assert_eq!(column_type(&schema, "raw"), ColumnType::Bytes);
}

/// A row with no `id` still infers a keyed schema: a required `id`
/// String key joins first, so no engine is ever keyless.
#[test]
fn a_row_without_id_infers_a_synthesized_key() {
    let row = Value::Object(HashMap::from([(
        "name".to_string(),
        Value::String("x".into()),
    )]));
    let schema = infer_schema_from_value(&row);
    let key: Vec<&str> = schema
        .columns
        .iter()
        .filter(|c| c.primary_key)
        .map(|c| c.name.as_str())
        .collect();
    assert_eq!(key, vec![DEFAULT_IDENTITY_COLUMN]);
    assert!(ColumnarSchema::new(schema.columns.clone()).is_ok());
    assert!(
        infer_schema_from_value(&Value::Integer(1))
            .columns
            .iter()
            .any(|c| c.primary_key)
    );
}

/// A base schema that already lists the reserved temporal columns keeps
/// one copy of each, at 0/1/2, typed Int64.
#[test]
fn prepend_keeps_one_copy_of_each_reserved_column() {
    let base = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable(TS_SYSTEM, ColumnType::String),
        ColumnDef::nullable(TS_VALID_FROM, ColumnType::Int64),
    ])
    .expect("valid base");
    let schema = prepend_bitemporal_columns(base);
    let names: Vec<&str> = schema.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, vec![TS_SYSTEM, TS_VALID_FROM, TS_VALID_UNTIL, "id"]);
    assert_eq!(column_type(&schema, TS_SYSTEM), ColumnType::Int64);
    assert!(ColumnarSchema::new(schema.columns.clone()).is_ok());
}
