// SPDX-License-Identifier: Apache-2.0

use super::column_def::ColumnDef;
use super::schema::*;
use crate::columnar::ColumnType;

#[test]
fn strict_schema_validation() {
    let schema = StrictSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("name", ColumnType::String),
    ]);
    assert!(schema.is_ok());
    assert!(StrictSchema::new(vec![]).is_err());
}

#[test]
fn schema_ops_trait() {
    let schema = StrictSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("name", ColumnType::String),
        ColumnDef::nullable("balance", ColumnType::Decimal(None)),
    ])
    .unwrap();
    assert_eq!(schema.len(), 3);
    assert_eq!(schema.column_index("balance"), Some(2));
    assert!(schema.column("nonexistent").is_none());
    assert_eq!(schema.primary_key_columns().len(), 1);
}

#[test]
fn strict_layout_helpers() {
    let schema = StrictSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("name", ColumnType::String),
        ColumnDef::nullable("balance", ColumnType::Decimal(None)),
        ColumnDef::nullable("bio", ColumnType::String),
    ])
    .unwrap();
    assert_eq!(schema.null_bitmap_size(), 1);
    assert_eq!(schema.fixed_fields_size(), 8 + 16);
    assert_eq!(schema.variable_column_count(), 2);
}

#[test]
fn columnar_schema_validation() {
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("time", ColumnType::Timestamp),
        ColumnDef::nullable("cpu", ColumnType::Float64),
    ]);
    assert!(schema.is_ok());
    assert_eq!(schema.unwrap().len(), 2);
}

#[test]
fn nullable_pk_rejected() {
    let cols = vec![ColumnDef {
        name: "id".into(),
        column_type: ColumnType::Int64,
        nullable: true,
        default: None,
        primary_key: true,
        modifiers: Vec::new(),
        generated_expr: None,
        generated_deps: Vec::new(),
        added_at_version: 1,
        int_width: None,
        float_width: None,
        backfill: None,
    }];
    assert!(matches!(
        StrictSchema::new(cols),
        Err(SchemaError::NullablePrimaryKey(_))
    ));
}

#[test]
fn added_columns_append_in_version_order_and_carry_their_backfill() {
    let base = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("v", ColumnType::Int64),
    ])
    .unwrap();
    let mut late = ColumnDef::nullable("late", ColumnType::String);
    late.added_at_version = 3;
    let mut early = ColumnDef::nullable("early", ColumnType::Int64);
    early.added_at_version = 2;
    early.backfill = Some(
        crate::columnar::ColumnBackfill::from_value(&crate::value::Value::Integer(5)).unwrap(),
    );
    let widened = base.with_added_columns(&[late, early.clone()]).unwrap();
    let names: Vec<&str> = widened.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "v", "early", "late"]);
    assert_eq!(widened.version, 3);
    assert_eq!(
        widened.columns[2].backfill_value().unwrap(),
        crate::value::Value::Integer(5)
    );

    // A column the schema already holds keeps its place and takes the metadata.
    let present = base
        .with_added_columns(&[early.clone()])
        .unwrap()
        .with_added_columns(&[early])
        .unwrap();
    assert_eq!(present.columns.len(), 3);

    let mut clash = ColumnDef::nullable("v", ColumnType::String);
    clash.added_at_version = 2;
    assert!(matches!(
        base.with_added_columns(&[clash]),
        Err(SchemaError::AddedColumnTypeMismatch(_))
    ));
}

#[test]
fn zero_vector_dim_rejected() {
    let cols = vec![ColumnDef::required("emb", ColumnType::Vector(0))];
    assert!(matches!(
        StrictSchema::new(cols),
        Err(SchemaError::ZeroVectorDim(_))
    ));
}

#[test]
fn bitemporal_columns_resolve_by_reserved_name() {
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required(TS_SYSTEM, ColumnType::Int64),
        ColumnDef::required(TS_VALID_FROM, ColumnType::Int64),
        ColumnDef::required(TS_VALID_UNTIL, ColumnType::Int64),
        ColumnDef::required("v", ColumnType::Int64),
    ])
    .unwrap();
    assert!(schema.is_bitemporal());
    assert_eq!(schema.ts_system_idx(), Some(0));
    assert_eq!(schema.ts_valid_from_idx(), Some(1));
    assert_eq!(schema.ts_valid_until_idx(), Some(2));

    let plain = ColumnarSchema::new(vec![ColumnDef::required("v", ColumnType::Int64)]).unwrap();
    assert!(!plain.is_bitemporal());
    assert_eq!(plain.ts_system_idx(), None);
    assert_eq!(plain.ts_valid_from_idx(), None);
    assert_eq!(plain.ts_valid_until_idx(), None);
}

#[test]
fn an_old_layout_keeps_column_order_across_several_drops() {
    let mut schema = StrictSchema::new(
        ["id", "a", "b", "c", "d"]
            .into_iter()
            .map(|name| ColumnDef::nullable(name, ColumnType::String))
            .collect(),
    )
    .unwrap();
    for name in ["a", "c"] {
        let position = schema.column_index(name).unwrap();
        let def = schema.columns.remove(position);
        schema.version += 1;
        schema.dropped_columns.push(DroppedColumn {
            def,
            position,
            dropped_at_version: schema.version,
        });
    }
    let names = |version| -> Vec<String> {
        schema
            .schema_for_version(version)
            .columns
            .into_iter()
            .map(|column| column.name)
            .collect()
    };
    assert_eq!(names(1), ["id", "a", "b", "c", "d"]);
    assert_eq!(names(2), ["id", "b", "c", "d"]);
    assert_eq!(names(3), ["id", "b", "d"]);
}
