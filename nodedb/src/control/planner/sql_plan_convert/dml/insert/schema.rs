// SPDX-License-Identifier: BUSL-1.1

pub(crate) use nodedb_types::DEFAULT_IDENTITY_COLUMN;
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};

/// Build a `ColumnarSchema` from raw catalog column-type strings.
///
/// `column_schema` is the list of `(column_name, type_str)` pairs from the
/// DDL catalog (`stored.fields`). Unknown type strings are treated as
/// `ColumnType::String` (matching the memtable's existing fallback).
///
/// `declared_key` is the collection's catalog `declared_primary_key`: every
/// declared key column, in schema order. Each is a schema primary-key
/// column, so two form a composite key. With no declared key column,
/// `identity_column` names the column that carries the row's identity: the
/// engine's resolved primary key. The column of that name is the schema
/// primary key. When no column carries that name, a required `String`
/// column is synthesized under it.
///
/// Returns `None` when `column_schema` is empty, meaning no catalog schema is
/// available, or when the resulting schema fails validation.
///
/// This is the single source of truth for turning a catalog's raw
/// `(name, type_str)` field list into a typed `ColumnarSchema` — shared by
/// the live SQL insert path (via [`build_schema_bytes`]) and
/// `bootstrap::data_plane::load_columnar_schema_seed`, which pre-registers
/// each columnar-family collection's real schema before WAL replay so a
/// fresh `MutationEngine` never falls back to type-lossy inference.
pub(crate) fn build_columnar_schema(
    column_schema: &[(String, String)],
    declared_key: &[String],
    identity_column: &str,
) -> Option<ColumnarSchema> {
    if column_schema.is_empty() {
        return None;
    }
    let is_key = |name: &str| {
        if declared_key.is_empty() {
            name == identity_column
        } else {
            declared_key.iter().any(|column| column == name)
        }
    };
    let mut cols = Vec::with_capacity(column_schema.len());
    let mut has_id = false;
    for (name, type_str) in column_schema {
        // `type_str` carries SQL modifiers such as `NOT NULL` or `PRIMARY KEY`
        // ("BIGINT NOT NULL", "DECIMAL(10, 2) NOT NULL"). The declared-type
        // resolver reads the leading type token and keeps a spaced parameter
        // list whole.
        let col_type = ColumnType::from_declared_type(type_str).unwrap_or(ColumnType::String);
        let (_, is_pk, is_not_null, _) =
            nodedb_sql::ddl_ast::collection_type::parse_column_type_str_full(type_str);
        let col = if is_key(name) {
            has_id = true;
            ColumnDef::required(name.clone(), col_type).with_primary_key()
        } else if is_not_null || is_pk {
            ColumnDef::required(name.clone(), col_type)
        } else {
            ColumnDef::nullable(name.clone(), col_type)
        };
        cols.push(col.with_declared_width(type_str));
    }
    // No column carries the identity: synthesize it. A declared key names
    // columns of the list, so it never synthesizes one.
    if !has_id && declared_key.is_empty() {
        cols.insert(
            0,
            ColumnDef::required(identity_column, ColumnType::String).with_primary_key(),
        );
    }
    ColumnarSchema::new(cols).ok()
}

/// The columns whose declared type carries `PRIMARY KEY`, in schema order:
/// what `CREATE COLLECTION` records as the catalog's `declared_primary_key`.
///
/// Empty when the DDL declares no key column. Two or more columns form a
/// composite key.
pub(crate) fn declared_key_columns(column_schema: &[(String, String)]) -> Vec<String> {
    column_schema
        .iter()
        .filter(|(_, type_str)| {
            nodedb_sql::ddl_ast::collection_type::parse_column_type_str_full(type_str).1
        })
        .map(|(name, _)| name.clone())
        .collect()
}

/// Build a `ColumnarSchema` from raw catalog column-type strings, then
/// serialize it as MessagePack for the `ColumnarOp::Insert::schema_bytes` field.
///
/// `declared_key` and `identity_column` are forwarded to
/// [`build_columnar_schema`] unchanged.
///
/// Returns an empty `Vec` when `column_schema` is empty or fails validation
/// — see [`build_columnar_schema`] for the typed builder this wraps.
pub(in super::super) fn build_schema_bytes(
    column_schema: &[(String, String)],
    declared_key: &[String],
    identity_column: &str,
) -> Vec<u8> {
    build_columnar_schema(column_schema, declared_key, identity_column)
        .map(|schema| zerompk::to_msgpack_vec(&schema).unwrap_or_default())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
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
        let schema =
            build_columnar_schema(&fields, &["id".to_string()], "id").expect("valid schema");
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
        let schema =
            build_columnar_schema(&fields, &["sku".to_string()], "id").expect("valid schema");
        assert_eq!(key_names(&schema), vec!["sku"]);
        let undeclared = fields_without_key();
        let schema = build_columnar_schema(&undeclared, &[], "id").expect("valid schema");
        assert_eq!(key_names(&schema), vec!["id"]);
    }

    fn fields_without_key() -> Vec<(String, String)> {
        fields(&[("x", "INT")])
    }
}
