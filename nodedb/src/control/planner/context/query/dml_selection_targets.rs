// SPDX-License-Identifier: BUSL-1.1

//! The rows a selection read returned, as the target of its write.

use nodedb_sql::types::{CompareOp, Filter, FilterExpr, SqlValue};
use nodedb_types::Value;

use crate::control::planner::sql_plan_convert::value::sql_value_to_nodedb_value;

/// Limit the write to the `matched` keys. A condition already in `filters`
/// stays beside them, so the write judges each selected row again.
pub(super) fn materialize_selection_targets(
    filters: &mut Vec<Filter>,
    target_keys: &mut Vec<SqlValue>,
    key_columns: &[String],
    matched: Vec<Vec<SqlValue>>,
    set_point_keys: bool,
) -> crate::Result<()> {
    let Some(first_key) = key_columns.first() else {
        return Err(crate::Error::Internal {
            detail: "DML selection query has no key columns".into(),
        });
    };
    if matched.is_empty() {
        *target_keys = Vec::new();
        *filters = vec![Filter {
            expr: FilterExpr::InList {
                field: first_key.clone(),
                values: Vec::new(),
            },
        }];
        return Ok(());
    }
    if key_columns.len() == 1 {
        let values: Vec<SqlValue> = matched
            .into_iter()
            .filter_map(|mut tuple| tuple.pop())
            .collect();
        *target_keys = if set_point_keys {
            values.clone()
        } else {
            Vec::new()
        };
        filters.insert(
            0,
            Filter {
                expr: FilterExpr::InList {
                    field: first_key.clone(),
                    values,
                },
            },
        );
        return Ok(());
    }
    *target_keys = Vec::new();
    let clauses = matched
        .into_iter()
        .map(|tuple| Filter {
            expr: FilterExpr::And(
                key_columns
                    .iter()
                    .zip(tuple)
                    .map(|(col, value)| Filter {
                        expr: FilterExpr::Comparison {
                            field: col.clone(),
                            op: CompareOp::Eq,
                            value,
                        },
                    })
                    .collect(),
            ),
        })
        .collect();
    filters.insert(
        0,
        Filter {
            expr: FilterExpr::Or(clauses),
        },
    );
    Ok(())
}

pub(super) fn canonical_tuple_bytes(tuple: &[SqlValue]) -> crate::Result<Vec<u8>> {
    let normalized: Vec<Value> = tuple
        .iter()
        .map(sql_value_to_nodedb_value)
        .map(normalize_zero_float)
        .collect();
    zerompk::to_msgpack_vec(&normalized).map_err(|error| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("DML selection key canonicalization: {error}"),
    })
}

fn normalize_zero_float(value: Value) -> Value {
    match value {
        Value::Float(0.0) => Value::Float(0.0),
        Value::Array(items) => Value::Array(items.into_iter().map(normalize_zero_float).collect()),
        other => other,
    }
}

pub(crate) fn nodedb_value_to_sql_value(value: &Value) -> crate::Result<SqlValue> {
    match value {
        Value::Null => Ok(SqlValue::Null),
        Value::Bool(b) => Ok(SqlValue::Bool(*b)),
        Value::Integer(i) => Ok(SqlValue::Int(*i)),
        Value::Float(f) => Ok(SqlValue::Float(*f)),
        Value::Decimal(d) => Ok(SqlValue::Decimal(*d)),
        Value::String(s) | Value::Ulid(s) | Value::Regex(s) => Ok(SqlValue::String(s.clone())),
        Value::Bytes(b) => Ok(SqlValue::Bytes(b.clone())),
        Value::Uuid(u) => Ok(SqlValue::Uuid(u.clone())),
        Value::NaiveDateTime(dt) => Ok(SqlValue::Timestamp(*dt)),
        Value::DateTime(dt) => Ok(SqlValue::Timestamptz(*dt)),
        Value::Duration(d) => Ok(SqlValue::Duration(*d)),
        Value::Geometry(g) => Ok(SqlValue::Geometry(g.clone())),
        Value::Array(items) | Value::Set(items) => Ok(SqlValue::Array(
            items
                .iter()
                .map(nodedb_value_to_sql_value)
                .collect::<crate::Result<_>>()?,
        )),
        Value::Object(map) => Ok(SqlValue::Object(
            map.iter()
                .map(|(k, v)| Ok((k.clone(), nodedb_value_to_sql_value(v)?)))
                .collect::<crate::Result<_>>()?,
        )),
        Value::Record { table, id } => Ok(SqlValue::String(format!("{table}:{id}"))),
        Value::Vector(v) => Ok(SqlValue::Array(
            v.iter().map(|f| SqlValue::Float(f64::from(*f))).collect(),
        )),
        other => Err(crate::Error::PlanError {
            detail: format!(
                "unsupported primary-key value returned by DML selection subquery: {other:?}"
            ),
        }),
    }
}

#[cfg(test)]
#[path = "dml_selection_targets_tests.rs"]
mod tests;
