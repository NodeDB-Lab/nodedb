// SPDX-License-Identifier: Apache-2.0

//! Plan construction for `INSERT` / `UPSERT` against a vector-primary
//! collection.

use crate::error::{Result, SqlError};
use crate::types::*;

/// Inputs to [`build_vector_primary_insert_plan`].
pub(crate) struct VectorPrimaryInsertParams<'a> {
    pub collection: &'a str,
    pub vpc: &'a nodedb_types::VectorPrimaryConfig,
    pub rows: Vec<Vec<(String, SqlValue)>>,
    pub volatile_defaults: bool,
    pub intent: VectorPrimaryInsertIntent,
    pub on_conflict_updates: Vec<(String, SqlExpr)>,
    pub primary_key: Option<String>,
    pub describing: bool,
}

/// Convert the elements of a vector literal to `f32`, treating `NULL`
/// placeholders as `0.0` during `Describe` (`describing = true`).
pub(crate) fn sql_values_to_vector(
    field: &str,
    items: &[SqlValue],
    describing: bool,
) -> Result<Vec<f32>> {
    items
        .iter()
        .map(|v| match v {
            SqlValue::Null if describing => Ok(0.0),
            SqlValue::Float(f) => Ok(*f as f32),
            SqlValue::Int(i) => Ok(*i as f32),
            SqlValue::Decimal(d) => {
                use rust_decimal::prelude::ToPrimitive;
                d.to_f32().ok_or_else(|| SqlError::Parse {
                    detail: format!("vector element decimal '{d}' is out of f32 range"),
                })
            }
            other => Err(SqlError::Parse {
                detail: format!("vector field '{field}' must contain numbers, got {other:?}"),
            }),
        })
        .collect()
}

/// Convert an assigned vector-column value to `f32` components.
///
/// The value must be an array literal. Anything else is refused by name.
pub(crate) fn sql_value_to_vector(
    field: &str,
    value: &SqlValue,
    describing: bool,
) -> Result<Vec<f32>> {
    match value {
        SqlValue::Null if describing => Ok(Vec::new()),
        SqlValue::Array(items) => sql_values_to_vector(field, items, describing),
        other => Err(SqlError::Parse {
            detail: format!("vector field '{field}' must be an array literal, got {other:?}"),
        }),
    }
}

/// Build a `SqlPlan::VectorPrimaryInsert` from parsed rows.
///
/// Extracts the vector-field column into `vector: Vec<f32>` and collects
/// all remaining columns into `payload_fields`. Rows missing the vector
/// column are rejected.
///
/// `rows` arrive with every declared DEFAULT already materialized, so a
/// defaulted key or payload column reaches `payload_fields` like a supplied
/// one. `volatile_defaults` reports whether any of those defaults was volatile,
/// which keeps the plan out of the physical-plan cache.
pub(crate) fn build_vector_primary_insert_plan(
    params: VectorPrimaryInsertParams<'_>,
) -> Result<Vec<SqlPlan>> {
    let VectorPrimaryInsertParams {
        collection,
        vpc,
        rows,
        volatile_defaults,
        intent,
        on_conflict_updates,
        primary_key,
        describing,
    } = params;
    let mut result_rows = Vec::with_capacity(rows.len());
    for row in rows {
        let mut vector: Option<Vec<f32>> = None;
        let mut payload_fields = std::collections::HashMap::new();

        for (col, val) in row {
            if col == vpc.vector_field {
                vector = Some(sql_value_to_vector(&vpc.vector_field, &val, describing)?);
            } else {
                payload_fields.insert(col, val);
            }
        }

        let vector = vector.ok_or_else(|| SqlError::Parse {
            detail: format!(
                "vector-primary INSERT missing required vector field '{}'",
                vpc.vector_field
            ),
        })?;

        result_rows.push(VectorPrimaryRow {
            vector,
            payload_fields,
        });
    }

    Ok(vec![SqlPlan::VectorPrimaryInsert(
        VectorPrimaryInsertPlan {
            returning: None,
            collection: collection.to_string(),
            field: vpc.vector_field.clone(),
            quantization: vpc.quantization,
            storage_dtype: vpc.storage_dtype,
            payload_indexes: vpc.payload_indexes.clone(),
            rows: result_rows,
            volatile_defaults,
            intent,
            on_conflict_updates,
            primary_key,
        },
    )])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vpc() -> nodedb_types::VectorPrimaryConfig {
        nodedb_types::VectorPrimaryConfig {
            vector_field: "emb".to_string(),
            dim: 3,
            ..Default::default()
        }
    }

    #[test]
    fn describing_accepts_null_and_null_array_placeholders_while_execute_refuses() {
        let cfg = vpc();
        for vec_val in [
            SqlValue::Null,
            SqlValue::Array(vec![SqlValue::Null, SqlValue::Null, SqlValue::Float(1.0)]),
        ] {
            let rows = vec![vec![
                ("id".to_string(), SqlValue::Null),
                ("emb".to_string(), vec_val.clone()),
            ]];
            build_vector_primary_insert_plan(VectorPrimaryInsertParams {
                collection: "vecs",
                vpc: &cfg,
                rows: rows.clone(),
                volatile_defaults: false,
                intent: VectorPrimaryInsertIntent::Insert,
                on_conflict_updates: Vec::new(),
                primary_key: Some("id".to_string()),
                describing: true,
            })
            .expect("Describe allows NULL placeholder vector");

            build_vector_primary_insert_plan(VectorPrimaryInsertParams {
                collection: "vecs",
                vpc: &cfg,
                rows,
                volatile_defaults: false,
                intent: VectorPrimaryInsertIntent::Insert,
                on_conflict_updates: Vec::new(),
                primary_key: Some("id".to_string()),
                describing: false,
            })
            .expect_err("Execute must still refuse NULL vector value");
        }
    }
}
