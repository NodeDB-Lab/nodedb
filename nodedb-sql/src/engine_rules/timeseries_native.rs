// SPDX-License-Identifier: Apache-2.0

//! Which aggregate shapes the grouped timeseries scan computes natively.
//!
//! The grouped scan groups by plain columns and one optional `time_bucket`
//! key, and accumulates `(function, column)` pairs over typed column
//! vectors. Every other shape runs as the generic aggregate over the raw
//! timeseries row source.

use crate::engine_rules::AggregateParams;
use crate::types::{AggregateExpr, ColumnInfo, Filter, FilterExpr, SqlDataType, SqlExpr};

/// Aggregate functions the grouped timeseries scan accumulates.
const NATIVE_FUNCTIONS: &[&str] = &["count", "sum", "avg", "min", "max", "ts_stddev"];

/// The grouped-scan form of an aggregate.
pub(super) struct NativeShape {
    /// Plain GROUP BY columns, without the `time_bucket` key.
    pub group_columns: Vec<String>,
    /// `time_bucket` width in milliseconds. 0 = no bucketing.
    pub bucket_interval_ms: i64,
}

/// `Some` when the grouped timeseries scan computes `p` exactly. `None`
/// when any part of it needs the generic aggregate.
pub(super) fn native_shape(p: &AggregateParams) -> Option<NativeShape> {
    // Grouping sets, input joins, and aggregates only HAVING names have no
    // grouped-scan form: its output carries every aggregate it computes.
    if p.grouping_sets.is_some()
        || p.input_joins
        || p.hidden_aggregates
        || p.filters.iter().any(has_expr_filter)
    {
        return None;
    }
    let mut group_columns = Vec::with_capacity(p.group_by.len());
    let mut bucket_interval_ms = 0;
    for (index, key) in p.group_by.iter().enumerate() {
        match key {
            SqlExpr::Column { name, .. } => group_columns.push(name.clone()),
            SqlExpr::Function { .. }
            | SqlExpr::BinaryOp { .. }
            | SqlExpr::UnaryOp { .. }
            | SqlExpr::Cast { .. }
            | SqlExpr::IsNull { .. }
            | SqlExpr::Case { .. }
            | SqlExpr::InList { .. }
            | SqlExpr::QuantifiedCompare { .. }
            | SqlExpr::Between { .. }
            | SqlExpr::Like { .. }
            | SqlExpr::ArrayLiteral(_)
            | SqlExpr::Literal(_)
            | SqlExpr::Subquery(_)
            | SqlExpr::Wildcard => match p.time_bucket {
                Some(tb)
                    if tb.group_index == index
                        && tb.interval_ms > 0
                        && buckets_time_key(key, p.time_key.as_deref()) =>
                {
                    bucket_interval_ms = tb.interval_ms;
                }
                _ => return None,
            },
        }
    }
    // A HAVING term over a `time_bucket` key binds to an expression name the
    // grouped scan's `bucket` column does not carry.
    if !p.having.is_empty() && bucket_interval_ms > 0 {
        return None;
    }
    p.aggregates
        .iter()
        .all(|a| native_aggregate(a, &p.columns))
        .then_some(NativeShape {
            group_columns,
            bucket_interval_ms,
        })
}

/// Whether `filter` contains a general SQL expression that requires row-level evaluation.
fn has_expr_filter(filter: &Filter) -> bool {
    match &filter.expr {
        FilterExpr::Expr(_) => true,
        FilterExpr::And(items) | FilterExpr::Or(items) => items.iter().any(has_expr_filter),
        FilterExpr::Not(inner) => has_expr_filter(inner),
        FilterExpr::Comparison { .. }
        | FilterExpr::InList { .. }
        | FilterExpr::Between { .. }
        | FilterExpr::IsNull { .. }
        | FilterExpr::IsNotNull { .. } => false,
    }
}

/// Whether the `time_bucket` call `key` buckets the collection's time key.
///
/// The grouped scan buckets by the time key only. A call over any other
/// column, an expression, or a collection whose time key is unknown needs
/// the generic aggregate, which buckets by the column the call names.
fn buckets_time_key(key: &SqlExpr, time_key: Option<&str>) -> bool {
    let (SqlExpr::Function { args, .. }, Some(time_key)) = (key, time_key) else {
        return false;
    };
    let mut columns = args.iter().filter_map(|arg| match arg {
        SqlExpr::Column { name, .. } => Some(name.as_str()),
        _ => None,
    });
    let bucketed = columns.next();
    let only_column = columns.next().is_none();
    let other_args_literal = args
        .iter()
        .all(|arg| matches!(arg, SqlExpr::Column { .. } | SqlExpr::Literal(_)));
    only_column
        && other_args_literal
        && bucketed.is_some_and(|name| name.eq_ignore_ascii_case(time_key))
}

/// Whether the grouped scan accumulates `a` exactly.
fn native_aggregate(a: &AggregateExpr, columns: &[ColumnInfo]) -> bool {
    if a.distinct
        || a.grouping_col_index.is_some()
        || a.filter_text.is_some()
        || !NATIVE_FUNCTIONS.contains(&a.function.as_str())
    {
        return false;
    }
    match a.args.as_slice() {
        [] | [SqlExpr::Wildcard] => a.function == "count",
        [SqlExpr::Column { name, .. }] => {
            columns.iter().find(|c| &c.name == name).is_some_and(|c| {
                a.function == "count"
                    || matches!(
                        c.data_type,
                        SqlDataType::Int64
                            | SqlDataType::Float64
                            | SqlDataType::Timestamp
                            | SqlDataType::Timestamptz
                    )
            })
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::SqlValue;

    fn bucket(column: &str) -> SqlExpr {
        SqlExpr::Function {
            name: "time_bucket".into(),
            args: vec![
                SqlExpr::Literal(SqlValue::String("1 hour".into())),
                SqlExpr::Column {
                    table: None,
                    name: column.into(),
                },
            ],
            distinct: false,
        }
    }

    /// Only a bucket of the time key takes the grouped scan.
    #[test]
    fn only_the_time_key_buckets_natively() {
        assert!(buckets_time_key(&bucket("ts"), Some("ts")));
        assert!(!buckets_time_key(&bucket("recorded_at"), Some("ts")));
        assert!(!buckets_time_key(&bucket("ts"), None));
    }
}
