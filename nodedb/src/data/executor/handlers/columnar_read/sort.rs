// SPDX-License-Identifier: BUSL-1.1

//! ORDER BY for columnar rows: sort-key evaluation and comparison.

use nodedb_physical::physical_plan::SortKeySpec;
use nodedb_types::value::Value;

/// Evaluate every sort key for one row.
///
/// A key that names a stored column reads straight out of the row. A computed
/// key (`ORDER BY 100 / weight`) is evaluated against the row, so the sort
/// orders by the value the client asked for instead of dropping the key and
/// answering in scan order. A zero divisor there fails the statement with
/// SQLSTATE `22012`, exactly as it does in the projection.
pub(in crate::data::executor) fn eval_row_sort_values(
    row: &[Value],
    schema: &nodedb_types::columnar::ColumnarSchema,
    sort_keys: &[SortKeySpec],
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Vec<Value>> {
    let mut out = Vec::with_capacity(sort_keys.len());
    let lookup = |field: &str| {
        if field == nodedb_query::expr::WHOLE_ROW_COLUMN {
            return Some(std::borrow::Cow::Owned(row_to_object(row, schema)));
        }
        schema
            .columns
            .iter()
            .rposition(|c| c.name == field)
            .and_then(|idx| row.get(idx))
            .map(std::borrow::Cow::Borrowed)
    };

    for key in sort_keys {
        if let Some(field) = key.as_column() {
            let value = schema
                .columns
                .iter()
                .position(|c| c.name == field)
                .and_then(|idx| row.get(idx).cloned())
                .unwrap_or(Value::Null);
            out.push(value);
            continue;
        }

        out.push(
            key.expr
                .eval_with(&lookup, crs)
                .map_err(crate::Error::from)?,
        );
    }
    Ok(out)
}

fn row_to_object(row: &[Value], schema: &nodedb_types::columnar::ColumnarSchema) -> Value {
    let mut map = std::collections::HashMap::with_capacity(schema.columns.len());
    for (idx, column) in schema.columns.iter().enumerate() {
        map.insert(
            column.name.clone(),
            row.get(idx).cloned().unwrap_or(Value::Null),
        );
    }
    Value::Object(map)
}

/// Compare two rows by their pre-evaluated sort values.
pub(in crate::data::executor) fn compare_sort_values(
    a: &[Value],
    b: &[Value],
    sort_keys: &[SortKeySpec],
) -> std::cmp::Ordering {
    for (idx, key) in sort_keys.iter().enumerate() {
        let av = a.get(idx).unwrap_or(&Value::Null);
        let bv = b.get(idx).unwrap_or(&Value::Null);
        // NULL placement comes from the key's NULLS FIRST/LAST setting and is
        // never reversed by the sort direction.
        let ord = match key.order_nulls(matches!(av, Value::Null), matches!(bv, Value::Null)) {
            Some(ord) => ord,
            None => key.direct(compare_values(av, bv)),
        };
        if ord != std::cmp::Ordering::Equal {
            return ord;
        }
    }
    std::cmp::Ordering::Equal
}

/// Compare two non-NULL values. NULL handling lives in the caller, which
/// applies the key's NULLS FIRST/LAST setting before reaching here.
///
/// The order is the one every engine sorts by. Two integers and two texts, the
/// common keys, skip its type dispatch.
fn compare_values(a: &Value, b: &Value) -> std::cmp::Ordering {
    match (a, b) {
        (Value::Integer(x), Value::Integer(y)) => x.cmp(y),
        (Value::String(x), Value::String(y)) => x.cmp(y),
        _ => nodedb_query::value_ops::compare_sort_values(a, b),
    }
}

#[cfg(test)]
#[path = "sort_tests.rs"]
mod tests;
