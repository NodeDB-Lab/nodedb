// SPDX-License-Identifier: BUSL-1.1

//! Generated-column evaluation and declared-type coercion for plan-time
//! materialized-sum source images.
//!
//! A cross-shard materialized-sum delta is settled on the Control Plane from
//! the source row's pre- and post-images before the Data Plane encodes and
//! stores the source row. Evaluating stored generated columns and running
//! declared-type coercion here — in the same order `FrozenDocumentBody::freeze`
//! and `build_point_update_image` run on write — keeps settled deltas and
//! generated join keys identical to the stored rows.

use nodedb_physical::physical_plan::{DeclaredColumn, GeneratedColumnSpec};
use nodedb_types::columnar::StrictSchema;
use nodedb_types::{CollectionKey, CollectionType, DatabaseId, DocumentMode, TenantId, Value};

use crate::control::planner::sql_plan_convert::dml::generated_eval_order;
use crate::control::server::shared::ddl::neutral::collection::declared_columns;
use crate::control::server::shared::ddl::neutral::collection::enforcement::build_generated_column_specs;
use crate::control::state::SharedState;
use crate::data::executor::strict_format::{coerce_declared_row, coerce_value};

#[derive(Debug, Clone)]
enum CoercionMode {
    /// No declared-type coercion applies (e.g. untyped schemaless source).
    None,
    /// Strict document collection: coerce every present non-null column.
    Strict(StrictSchema),
    /// Schemaless document collection with declared numeric/typed columns.
    Declared(Vec<DeclaredColumn>),
}

/// Materializes stored generated columns and coerces declared fields on a
/// source row image under its collection's catalog schema.
#[derive(Debug, Clone)]
pub(in crate::control::planner) struct SourceCoercer {
    mode: CoercionMode,
    generated: Vec<GeneratedColumnSpec>,
    generated_order: Vec<usize>,
}

impl SourceCoercer {
    /// A no-op coercer for collections without schema or generated columns.
    pub(in crate::control::planner) fn none() -> Self {
        Self {
            mode: CoercionMode::None,
            generated: Vec::new(),
            generated_order: Vec::new(),
        }
    }

    #[cfg(test)]
    pub(in crate::control::planner) fn strict(
        schema: StrictSchema,
        generated: Vec<GeneratedColumnSpec>,
    ) -> crate::Result<Self> {
        let generated_order = generated_eval_order("test", &generated)?;
        Ok(Self {
            mode: CoercionMode::Strict(schema),
            generated,
            generated_order,
        })
    }

    #[cfg(test)]
    pub(in crate::control::planner) fn declared(
        declared: Vec<DeclaredColumn>,
        generated: Vec<GeneratedColumnSpec>,
    ) -> crate::Result<Self> {
        let generated_order = generated_eval_order("test", &generated)?;
        Ok(Self {
            mode: if declared.is_empty() {
                CoercionMode::None
            } else {
                CoercionMode::Declared(declared)
            },
            generated,
            generated_order,
        })
    }

    /// Build a coercer for `collection` from the catalog.
    ///
    /// Returns [`SourceCoercer::none`] when the collection is absent from the
    /// catalog or carries neither declared columns nor generated columns.
    pub(in crate::control::planner) fn for_collection(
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
            return Ok(Self::none());
        };
        let generated = build_generated_column_specs(&coll);
        let generated_order = generated_eval_order(source.name(), &generated)?;
        let mode = match &coll.collection_type {
            CollectionType::Document(DocumentMode::Strict(schema)) => {
                CoercionMode::Strict(schema.clone())
            }
            CollectionType::Document(DocumentMode::Schemaless) => {
                let declared = declared_columns(&coll);
                if declared.is_empty() {
                    CoercionMode::None
                } else {
                    CoercionMode::Declared(declared)
                }
            }
            _ => CoercionMode::None,
        };
        Ok(Self {
            mode,
            generated,
            generated_order,
        })
    }

    /// Whether the source collection defines any stored generated columns.
    pub(in crate::control::planner) fn has_generated_columns(&self) -> bool {
        !self.generated.is_empty()
    }

    /// Extract join values from raw submitted bodies, materializing generated
    /// columns first when the source declares any.
    pub(super) fn body_join_values(
        &self,
        bindings: &[nodedb_physical::physical_plan::MaterializedSumBinding],
        bodies: &[&[u8]],
        crs: &nodedb_crs::CrsContext<'_>,
    ) -> crate::Result<Vec<(usize, String)>> {
        if !self.has_generated_columns() {
            let mut out = Vec::new();
            for (idx, binding) in bindings.iter().enumerate() {
                for body in bodies {
                    if let Some(v) =
                        super::extract::join_value_from_body(body, &binding.join_column)
                    {
                        out.push((idx, v));
                    }
                }
            }
            return Ok(out);
        }
        let mut materialized = Vec::with_capacity(bodies.len());
        for body in bodies {
            if let Ok(mut doc) = crate::data::executor::response_codec::decode_row_body(body) {
                self.coerce_row(&mut doc, crs)?;
                materialized.push(doc);
            }
        }
        let mut out = Vec::new();
        for (idx, binding) in bindings.iter().enumerate() {
            for doc in &materialized {
                if let Some(v) = crate::query::binding_join_value_typed(binding, doc) {
                    out.push((idx, v));
                }
            }
        }
        Ok(out)
    }

    /// Evaluate stored generated columns in dependency order and coerce every
    /// declared field present in `row`, in place, matching
    /// `FrozenDocumentBody::freeze` and `build_point_update_image`.
    pub(in crate::control::planner) fn coerce_row(
        &self,
        row: &mut Value,
        crs: &nodedb_crs::CrsContext<'_>,
    ) -> crate::Result<()> {
        if !matches!(row, Value::Object(_)) {
            return Ok(());
        }
        for &idx in &self.generated_order {
            let spec = &self.generated[idx];
            let value = spec.expr.eval(row, crs).map_err(crate::Error::from)?;
            if let Value::Object(fields) = row {
                fields.insert(spec.name.clone(), value);
            }
        }
        let Value::Object(fields) = row else {
            return Ok(());
        };
        match &self.mode {
            CoercionMode::None => Ok(()),
            CoercionMode::Strict(schema) => {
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
            CoercionMode::Declared(declared) => coerce_declared_row(fields, declared),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::str::FromStr;

    use nodedb_query::expr::{BinaryOp, SqlExpr};
    use nodedb_types::columnar::{ColumnDef, ColumnType, DecimalTypmod};
    use rust_decimal::Decimal;

    use super::*;

    fn crs() -> nodedb_crs::CrsContext<'static> {
        nodedb_crs::CrsContext::builtin_only()
    }

    fn row_with_amount(raw: &str) -> Value {
        let mut fields = HashMap::new();
        fields.insert("acct".to_string(), Value::String("a1".to_string()));
        fields.insert(
            "amount".to_string(),
            Value::Decimal(Decimal::from_str(raw).expect("decimal")),
        );
        Value::Object(fields)
    }

    fn mul_spec(name: &str, lhs: &str, rhs: &str) -> GeneratedColumnSpec {
        GeneratedColumnSpec {
            name: name.to_string(),
            expr: SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column(lhs.to_string())),
                op: BinaryOp::Mul,
                right: Box::new(SqlExpr::Column(rhs.to_string())),
            },
            depends_on: vec![lhs.to_string(), rhs.to_string()],
        }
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
        let coercer = SourceCoercer::strict(schema, Vec::new()).expect("coercer");

        let mut row = row_with_amount("12.1550");
        coercer.coerce_row(&mut row, &crs()).expect("coerce strict");
        assert_eq!(
            row.get("amount"),
            Some(&Value::Decimal(Decimal::from_str("12.16").expect("12.16")))
        );

        let mut small = row_with_amount("0.005");
        coercer
            .coerce_row(&mut small, &crs())
            .expect("coerce strict small");
        assert_eq!(
            small.get("amount"),
            Some(&Value::Decimal(Decimal::from_str("0.01").expect("0.01")))
        );
    }

    #[test]
    fn declared_coercer_rounds_schemaless_decimal_to_declared_scale() {
        let declared =
            DeclaredColumn::from_declared("amount", "DECIMAL(12,2)").expect("declared decimal");
        let coercer = SourceCoercer::declared(vec![declared], Vec::new()).expect("coercer");

        let mut row = row_with_amount("12.1550");
        coercer
            .coerce_row(&mut row, &crs())
            .expect("coerce declared");
        assert_eq!(
            row.get("amount"),
            Some(&Value::Decimal(Decimal::from_str("12.16").expect("12.16")))
        );

        let mut small = row_with_amount("0.005");
        coercer
            .coerce_row(&mut small, &crs())
            .expect("coerce declared small");
        assert_eq!(
            small.get("amount"),
            Some(&Value::Decimal(Decimal::from_str("0.01").expect("0.01")))
        );
    }

    #[test]
    fn coercer_evaluates_chained_generated_columns_before_scale_coercion() {
        let typmod = DecimalTypmod::new(12, 2).expect("typmod");
        let schema = StrictSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("qty", ColumnType::Int64),
            ColumnDef::nullable("price", ColumnType::Decimal(Some(typmod))),
            ColumnDef::nullable("sub", ColumnType::Decimal(Some(typmod))),
            ColumnDef::nullable("total", ColumnType::Decimal(Some(typmod))),
        ])
        .expect("schema");
        // Listed out of dependency order to exercise topological sorting.
        let total_spec = GeneratedColumnSpec {
            name: "total".to_string(),
            expr: SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column("sub".to_string())),
                op: BinaryOp::Add,
                right: Box::new(SqlExpr::Literal(Value::Decimal(
                    Decimal::from_str("0.005").expect("0.005"),
                ))),
            },
            depends_on: vec!["sub".to_string()],
        };
        let coercer =
            SourceCoercer::strict(schema, vec![total_spec, mul_spec("sub", "qty", "price")])
                .expect("coercer");

        let mut row = Value::Object(HashMap::from([
            ("id".to_string(), Value::Integer(1)),
            ("qty".to_string(), Value::Integer(3)),
            (
                "price".to_string(),
                Value::Decimal(Decimal::from_str("5.00").expect("5.00")),
            ),
            (
                "total".to_string(),
                Value::Decimal(Decimal::from_str("10.00").expect("stale")),
            ),
        ]));
        coercer.coerce_row(&mut row, &crs()).expect("coerce");
        assert_eq!(
            row.get("sub"),
            Some(&Value::Decimal(Decimal::from_str("15.00").expect("15.00")))
        );
        assert_eq!(
            row.get("total"),
            Some(&Value::Decimal(Decimal::from_str("15.01").expect("15.01")))
        );
    }
}
