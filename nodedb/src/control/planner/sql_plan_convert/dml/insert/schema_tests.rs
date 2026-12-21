use nodedb_types::columnar::{DecimalTypmod, FloatWidth, IntWidth};

use super::*;

#[test]
fn columnar_schema_keeps_declared_widths_and_typmods() {
    let fields: Vec<(String, String)> = [
        ("id", "BIGINT PRIMARY KEY"),
        ("s", "SMALLINT NOT NULL"),
        ("r", "REAL"),
        ("d", "DECIMAL(10, 2) NOT NULL"),
    ]
    .into_iter()
    .map(|(name, declared)| (name.to_string(), declared.to_string()))
    .collect();
    let schema = build_columnar_schema(&fields, &["id".to_string()], "id").expect("valid schema");
    let column = |name: &str| {
        schema
            .columns
            .iter()
            .find(|c| c.name == name)
            .cloned()
            .expect("column present")
    };
    assert_eq!(column("id").int_width, Some(IntWidth::I64));
    assert_eq!(column("s").int_width, Some(IntWidth::I16));
    assert_eq!(column("r").float_width, Some(FloatWidth::F32));
    assert_eq!(
        column("d").column_type,
        ColumnType::Decimal(Some(DecimalTypmod::new(10, 2).expect("valid typmod")))
    );
}

fn fields(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(name, declared)| (name.to_string(), declared.to_string()))
        .collect()
}

fn key_names(schema: &ColumnarSchema) -> Vec<&str> {
    schema
        .columns
        .iter()
        .filter(|c| c.primary_key)
        .map(|c| c.name.as_str())
        .collect()
}

#[test]
fn every_declared_key_column_is_a_schema_key_column() {
    let fields = fields(&[
        ("region", "TEXT PRIMARY KEY"),
        ("id", "INT PRIMARY KEY"),
        ("x", "INT"),
    ]);
    let declared = declared_key_columns(&fields);
    assert_eq!(declared, vec!["region", "id"]);
    let schema = build_columnar_schema(&fields, &declared, "id").expect("valid schema");
    assert_eq!(key_names(&schema), vec!["region", "id"]);
}

#[test]
fn a_single_declared_key_is_unchanged() {
    let fields = fields(&[("sku", "TEXT PRIMARY KEY"), ("x", "INT")]);
    let schema = build_columnar_schema(&fields, &["sku".to_string()], "id").expect("valid schema");
    assert_eq!(key_names(&schema), vec!["sku"]);
    let undeclared = fields_without_key();
    let schema = build_columnar_schema(&undeclared, &[], "id").expect("valid schema");
    assert_eq!(key_names(&schema), vec!["id"]);
}

fn fields_without_key() -> Vec<(String, String)> {
    fields(&[("x", "INT")])
}
