// SPDX-License-Identifier: Apache-2.0

//! A declared scalar column of a schemaless document or KV collection.
//!
//! These engines store a row as a MessagePack map. The Data Plane re-types
//! every value written to one of these columns by the rule the strict encoder
//! applies, declared integer or float width included. The Control Plane
//! derives the list from the catalog and ships it on `DocumentOp::Register`:
//! from the declared text for a schemaless collection, from the typed schema
//! for a KV collection.

use nodedb_types::columnar::{ColumnDef, ColumnType, FloatWidth, IntWidth};

/// One declared column whose stored value the write path re-types.
#[derive(
    Debug,
    Clone,
    PartialEq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct DeclaredColumn {
    /// The field name, as the catalog records it.
    pub name: String,
    /// The declared type. A `Decimal` carries its typmod, when it has one.
    pub column_type: ColumnType,
    /// The declared integer width. `SMALLINT` and `INTEGER` bound the value.
    pub int_width: Option<IntWidth>,
    /// The declared float width. `REAL` refuses a finite value past `f32`.
    pub float_width: Option<FloatWidth>,
    /// Whether a raw KV body holds this column. A raw body is one value with
    /// no field name. `false` outside a KV collection.
    pub raw_body: bool,
}

impl DeclaredColumn {
    /// The column `name` declared as `declared`, the DDL type text with its
    /// modifiers.
    ///
    /// `Some` only for a type that fixes the stored value: a number, a
    /// boolean, text, a UUID, an interval, or a vector. Every other declared
    /// type is stored as given and returns `None`.
    pub fn from_declared(name: &str, declared: &str) -> Option<Self> {
        let column_type = ColumnType::from_declared_type(declared)?;
        if !fixes_stored_value(&column_type) {
            return None;
        }
        Some(Self {
            name: name.to_string(),
            column_type,
            int_width: IntWidth::from_declared_type(declared),
            float_width: FloatWidth::from_declared_type(declared),
            raw_body: false,
        })
    }

    /// The typed schema column `column`, with its declared width.
    ///
    /// `Some` for a column type that fixes the stored value, as
    /// [`Self::from_declared`] decides, and for a timestamp. A typed schema
    /// stores a timestamp as an instant, whichever route wrote its text.
    pub fn from_column_def(column: &ColumnDef) -> Option<Self> {
        let instant = matches!(
            column.column_type,
            ColumnType::Timestamp | ColumnType::Timestamptz
        );
        (instant || fixes_stored_value(&column.column_type)).then(|| Self {
            name: column.name.clone(),
            column_type: column.column_type,
            int_width: column.int_width,
            float_width: column.float_width,
            raw_body: false,
        })
    }
}

/// Whether a column of `column_type` fixes the value it stores. A plain
/// `DECIMAL` fixes the value as a decimal at the scale it is given, and a
/// `DECIMAL(p,s)` fits it to `s`. A text column holds the text of a number:
/// a stored number would group, sort and match `LIKE` as a number.
fn fixes_stored_value(column_type: &ColumnType) -> bool {
    matches!(
        column_type,
        ColumnType::Int64
            | ColumnType::Float64
            | ColumnType::Decimal(_)
            | ColumnType::Vector(_)
            | ColumnType::Bool
            | ColumnType::String
            | ColumnType::Uuid
            | ColumnType::Duration
    )
}

#[cfg(test)]
mod tests {
    use nodedb_types::columnar::DecimalTypmod;

    use super::*;

    #[test]
    fn numeric_declarations_resolve_with_their_width() {
        let small = DeclaredColumn::from_declared("n", "SMALLINT NOT NULL").expect("smallint");
        assert_eq!(small.column_type, ColumnType::Int64);
        assert_eq!(small.int_width, Some(IntWidth::I16));

        let real = DeclaredColumn::from_declared("r", "REAL").expect("real");
        assert_eq!(real.column_type, ColumnType::Float64);
        assert_eq!(real.float_width, Some(FloatWidth::F32));

        let typmod = DecimalTypmod::new(5, 2).expect("valid typmod");
        let dec = DeclaredColumn::from_declared("d", "DECIMAL(5, 2)").expect("decimal");
        assert_eq!(dec.column_type, ColumnType::Decimal(Some(typmod)));

        let plain = DeclaredColumn::from_declared("d", "DECIMAL").expect("plain decimal");
        assert_eq!(plain.column_type, ColumnType::Decimal(None));
    }

    #[test]
    fn schema_column_keeps_its_declared_width() {
        let small = ColumnDef::nullable("n", ColumnType::Int64).with_declared_width("SMALLINT");
        let declared = DeclaredColumn::from_column_def(&small).expect("integer column");
        assert_eq!(declared.int_width, Some(IntWidth::I16));
        assert_eq!(
            declared,
            DeclaredColumn::from_declared("n", "SMALLINT").expect("smallint")
        );
        assert!(
            DeclaredColumn::from_column_def(&ColumnDef::nullable("t", ColumnType::Json)).is_none()
        );
        let uuid = DeclaredColumn::from_column_def(&ColumnDef::nullable("u", ColumnType::Uuid))
            .expect("uuid column");
        assert_eq!(uuid.column_type, ColumnType::Uuid);
        let dur = DeclaredColumn::from_column_def(&ColumnDef::nullable("d", ColumnType::Duration))
            .expect("duration column");
        assert_eq!(dur.column_type, ColumnType::Duration);
    }

    #[test]
    fn other_declarations_are_not_retyped() {
        assert_eq!(
            DeclaredColumn::from_declared("c", "VECTOR(3)").map(|d| d.column_type),
            Some(ColumnType::Vector(3))
        );
        for declared in ["JSONB", "TIMESTAMP", "unknown"] {
            assert!(
                DeclaredColumn::from_declared("c", declared).is_none(),
                "{declared}"
            );
        }
    }
}
