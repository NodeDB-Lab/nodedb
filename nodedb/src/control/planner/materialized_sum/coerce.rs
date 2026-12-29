// SPDX-License-Identifier: BUSL-1.1

//! Declared-type coercion for plan-time materialized-sum source images.
//!
//! A cross-shard materialized-sum delta is settled on the Control Plane from
//! the source row's pre- and post-images before the Data Plane encodes and
//! stores the source row. Running the same declared-type coercion here that
//! `FrozenDocumentBody::freeze` runs on write keeps settled deltas identical
//! to the stored row values — for example, `11.05 * 1.10 = 12.1550` rounds to
//! `12.16` under `DECIMAL(12,2)` on both strict and schemaless sources before
//! the delta is folded.

use nodedb_physical::physical_plan::DeclaredColumn;
use nodedb_types::columnar::StrictSchema;
use nodedb_types::{CollectionKey, CollectionType, DatabaseId, DocumentMode, TenantId, Value};

use crate::control::server::shared::ddl::neutral::collection::declared_columns;
use crate::control::state::SharedState;
use crate::data::executor::strict_format::{coerce_declared_row, coerce_value};

/// Coerces a source row's fields under its collection's declared schema.
#[derive(Debug, Clone)]
pub(super) enum SourceCoercer {
    /// No declared-type coercion applies (e.g. untyped schemaless source).
    None,
    /// Strict document collection: coerce every present non-null column.
    Strict(StrictSchema),
    /// Schemaless document collection with declared numeric columns.
    Declared(Vec<DeclaredColumn>),
}

impl SourceCoercer {
    /// Build a coercer for `collection` from the catalog.
    ///
    /// Returns [`SourceCoercer::None`] when the collection is absent from the
    /// catalog or carries no declared numeric/strict columns.
    pub(super) fn for_collection(
        state: &SharedState,
        tenant_id: TenantId,
        database_id: DatabaseId,
        collection: &str,
    ) -> crate::Result<Self> {
        let source = CollectionKey::from_qualified_str(database_id, collection)?;
        let Some(coll) = state.credentials.catalog().get_collection(
            database_id,
            tenant_id.as_u64(),
            source.name(),
        )?
        else {
            return Ok(Self::None);
        };
        Ok(match &coll.collection_type {
            CollectionType::Document(DocumentMode::Strict(schema)) => Self::Strict(schema.clone()),
            CollectionType::Document(DocumentMode::Schemaless) => {
                let declared = declared_columns(&coll);
                if declared.is_empty() {
                    Self::None
                } else {
                    Self::Declared(declared)
                }
            }
            _ => Self::None,
        })
    }

    /// Coerce every declared field present in `row`, in place, matching
    /// `FrozenDocumentBody::freeze`.
    pub(super) fn coerce_row(&self, row: &mut Value) -> crate::Result<()> {
        let Value::Object(fields) = row else {
            return Ok(());
        };
        match self {
            Self::None => Ok(()),
            Self::Strict(schema) => {
                for column in &schema.columns {
                    if nodedb_types::columnar::schema::is_reserved_bitemporal_column(&column.name) {
                        continue;
                    }
                    if let Some(value) = fields.get_mut(&column.name)
                        && !matches!(value, Value::Null)
                    {
                        *value = coerce_value(value, column)?;
                    }
                }
                Ok(())
            }
            Self::Declared(declared) => coerce_declared_row(fields, declared),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::str::FromStr;

    use nodedb_types::columnar::{ColumnDef, ColumnType, DecimalTypmod};
    use rust_decimal::Decimal;

    use super::*;

    fn row_with_amount(raw: &str) -> Value {
        let mut fields = HashMap::new();
        fields.insert("acct".to_string(), Value::String("a1".to_string()));
        fields.insert(
            "amount".to_string(),
            Value::Decimal(Decimal::from_str(raw).expect("decimal")),
        );
        Value::Object(fields)
    }

    #[test]
    fn strict_coercer_rounds_decimal_to_declared_scale() {
        let typmod = DecimalTypmod::new(12, 2).expect("typmod");
        let schema = StrictSchema::new(vec![
            ColumnDef::required("id", ColumnType::String).with_primary_key(),
            ColumnDef::nullable("acct", ColumnType::String),
            ColumnDef::nullable("amount", ColumnType::Decimal(Some(typmod))),
        ])
        .expect("schema");
        let coercer = SourceCoercer::Strict(schema);

        let mut row = row_with_amount("12.1550");
        coercer.coerce_row(&mut row).expect("coerce strict");
        assert_eq!(
            row.get("amount"),
            Some(&Value::Decimal(Decimal::from_str("12.16").expect("12.16")))
        );

        let mut small = row_with_amount("0.005");
        coercer.coerce_row(&mut small).expect("coerce strict small");
        assert_eq!(
            small.get("amount"),
            Some(&Value::Decimal(Decimal::from_str("0.01").expect("0.01")))
        );
    }

    #[test]
    fn declared_coercer_rounds_schemaless_decimal_to_declared_scale() {
        let declared =
            DeclaredColumn::from_declared("amount", "DECIMAL(12,2)").expect("declared decimal");
        let coercer = SourceCoercer::Declared(vec![declared]);

        let mut row = row_with_amount("12.1550");
        coercer.coerce_row(&mut row).expect("coerce declared");
        assert_eq!(
            row.get("amount"),
            Some(&Value::Decimal(Decimal::from_str("12.16").expect("12.16")))
        );

        let mut small = row_with_amount("0.005");
        coercer
            .coerce_row(&mut small)
            .expect("coerce declared small");
        assert_eq!(
            small.get("amount"),
            Some(&Value::Decimal(Decimal::from_str("0.01").expect("0.01")))
        );
    }
}
