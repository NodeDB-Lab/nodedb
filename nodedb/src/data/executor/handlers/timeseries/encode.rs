// SPDX-License-Identifier: BUSL-1.1

//! MessagePack encoding for grouped timeseries aggregate results.

use nodedb_query::agg_key::canonical_agg_key;

use crate::data::executor::core_loop::TsGroupKeyKind;
use crate::data::executor::handlers::columnar_read::rmpv_time_cell;
use crate::engine::timeseries::columnar_memtable::TimeKind;
use crate::engine::timeseries::grouped_scan::GroupCell;
use crate::util::rmpv_value::value_to_rmpv;

/// The wire types of a grouped result's key columns.
pub(in crate::data::executor) struct GroupedKeyTypes<'a> {
    /// One kind per GROUP BY column, in `group_by` order.
    pub group_key_kinds: &'a [TsGroupKeyKind],
    /// One kind per aggregate, in `aggregates` order: the kind of the column
    /// the aggregate reads. `MIN` / `MAX` / `FIRST` / `LAST` over an instant
    /// column render as a typed instant.
    pub aggregate_kinds: &'a [TsGroupKeyKind],
    /// The kind of the collection's time key, which the `bucket` column
    /// derives from.
    pub bucket_kind: TimeKind,
}

/// Render one `MIN` / `MAX` / `FIRST` / `LAST` cell with its column's type.
///
/// The accumulator holds an instant column's cell as the integer storage
/// holds. That integer renders as a typed instant, as the column renders
/// ungrouped. Every other cell keeps its own type.
fn extreme_value(
    value: Option<&nodedb_types::Value>,
    kind: TsGroupKeyKind,
) -> crate::Result<rmpv::Value> {
    match (value, kind) {
        (Some(nodedb_types::Value::Integer(n)), TsGroupKeyKind::Instant(k)) => {
            rmpv_time_cell(TimeKind::Instant(k), *n)
        }
        (Some(v), _) => Ok(value_to_rmpv(v)),
        (None, _) => Ok(rmpv::Value::Nil),
    }
}

/// How a grouped result is bucketed, filtered, ordered, and cut.
pub(in crate::data::executor) struct GroupedOutputShape<'a> {
    /// Maximum number of rows returned.
    pub limit: usize,
    /// Time bucket width in milliseconds. Zero means no `bucket` column.
    pub bucket_interval_ms: i64,
    /// ORDER BY keys applied after HAVING.
    pub sort_keys: &'a [nodedb_physical::physical_plan::SortKeySpec],
    /// HAVING filters applied to the finalized group rows.
    pub having: &'a [crate::bridge::scan_filter::ScanFilter],
    /// `(encoded key, output name)` of each output column, in SELECT-list
    /// order, applied after sort and limit. Empty keeps the encoded keys.
    pub output_columns: &'a [(String, String)],
}

/// `row` as exactly the columns `output_columns` names, in that order.
///
/// Each output column takes the value the row holds under its encoded key,
/// or NULL when the row holds none. Two output columns can read one key:
/// `AVG(v) AS a, AVG(v) AS b` both read `avg(v)`. An empty `output_columns`
/// returns `row` unchanged.
pub(super) fn select_output_columns(
    row: rmpv::Value,
    output_columns: &[(String, String)],
) -> rmpv::Value {
    if output_columns.is_empty() {
        return row;
    }
    let rmpv::Value::Map(fields) = row else {
        return row;
    };
    let selected = output_columns
        .iter()
        .map(|(key, name)| {
            let value = fields
                .iter()
                .find(|(k, _)| k.as_str() == Some(key.as_str()))
                .map_or(rmpv::Value::Nil, |(_, v)| v.clone());
            (rmpv::Value::String(name.as_str().into()), value)
        })
        .collect();
    rmpv::Value::Map(selected)
}

/// Render one GROUP BY key cell with the type its column carries ungrouped.
///
/// A NULL cell renders NULL; an empty-string symbol renders `''`. An integer
/// cell of a declared instant column is its millisecond count and renders as
/// a typed instant, exactly as row emission renders it, so the two routes to
/// one stored instant render it identically.
fn group_key_value(cell: Option<&GroupCell>, kind: TsGroupKeyKind) -> crate::Result<rmpv::Value> {
    Ok(match cell {
        None | Some(GroupCell::Null) => rmpv::Value::Nil,
        Some(GroupCell::Text(text)) => rmpv::Value::String(text.as_str().into()),
        Some(GroupCell::Float(bits)) => rmpv::Value::F64(f64::from_bits(*bits)),
        Some(GroupCell::Int(n)) => match kind {
            TsGroupKeyKind::Instant(k) => rmpv_time_cell(TimeKind::Instant(k), *n)?,
            TsGroupKeyKind::Integer
            | TsGroupKeyKind::Float
            | TsGroupKeyKind::Text
            | TsGroupKeyKind::Decimal
            | TsGroupKeyKind::Uuid
            | TsGroupKeyKind::Bool => rmpv::Value::Integer((*n).into()),
        },
        // A decimal, UUID or boolean key carries its own type.
        Some(cell @ (GroupCell::Decimal(_) | GroupCell::Uuid(_) | GroupCell::Bool(_))) => {
            value_to_rmpv(&cell.to_value())
        }
    })
}

/// Serialize GroupedAggResult directly to MessagePack bytes.
///
/// Avoids building `Vec<serde_json::Value>` (2M allocations for 2M groups).
/// Writes an array of maps directly to the MessagePack buffer.
///
/// Each group's typed key carries its time bucket when the query buckets,
/// then one cell per GROUP BY column. The `bucket` column is derived from
/// the collection's time key and renders with that column's own kind,
/// `key_types.bucket_kind`.
pub(in crate::data::executor) fn encode_grouped_results(
    result: &crate::engine::timeseries::grouped_scan::GroupedAggResult,
    group_by: &[String],
    aggregates: &[(String, String)],
    shape: GroupedOutputShape<'_>,
    key_types: GroupedKeyTypes<'_>,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Vec<u8>> {
    let GroupedOutputShape {
        limit,
        bucket_interval_ms,
        sort_keys,
        having,
        output_columns,
    } = shape;
    let GroupedKeyTypes {
        group_key_kinds,
        aggregate_kinds,
        bucket_kind,
    } = key_types;
    let has_bucket = bucket_interval_ms > 0;
    // An ordered or HAVING-filtered query has to see every group before
    // cutting to `limit`: groups arrive in hash-map order, so the first
    // `limit` of them are an arbitrary subset. Other queries keep the cheap
    // early cut.
    let gather = if sort_keys.is_empty() && having.is_empty() {
        limit
    } else {
        usize::MAX
    };
    let num_groups = result.groups.len().min(gather);

    // Pre-compute aggregate key names once (not per group).
    let agg_keys: Vec<String> = aggregates
        .iter()
        .map(|(op, field)| canonical_agg_key(op, field))
        .collect();

    // Fields per row: group_by columns + aggregates + optional bucket.
    let fields_per_row = group_by.len() + aggregates.len() + if has_bucket { 1 } else { 0 };

    let mut rows: Vec<rmpv::Value> = Vec::with_capacity(num_groups);

    for (count, (key, accums)) in result.groups.iter().enumerate() {
        if count >= gather {
            break;
        }

        let mut fields: Vec<(rmpv::Value, rmpv::Value)> = Vec::with_capacity(fields_per_row);

        if has_bucket {
            let bucket_ts = key.bucket.ok_or(crate::Error::Internal {
                detail: "a bucketed timeseries group has no bucket in its key".into(),
            })?;
            fields.push((
                rmpv::Value::String("bucket".into()),
                rmpv_time_cell(bucket_kind, bucket_ts)?,
            ));
        }
        for (i, field) in group_by.iter().enumerate() {
            let kind = group_key_kinds
                .get(i)
                .copied()
                .unwrap_or(TsGroupKeyKind::Text);
            let val = group_key_value(key.cells.get(i), kind)?;
            fields.push((rmpv::Value::String(field.as_str().into()), val));
        }

        for (agg_idx, agg_key) in agg_keys.iter().enumerate() {
            let accum = &accums[agg_idx];
            let op = &aggregates[agg_idx].0;
            // SUM is exact; MIN / MAX / FIRST / LAST keep the column's own
            // type, so an integer column stays an integer and an instant
            // column stays an instant.
            let kind = aggregate_kinds
                .get(agg_idx)
                .copied()
                .unwrap_or(TsGroupKeyKind::Text);
            let val = match op.as_str() {
                "count" => rmpv::Value::Integer((accum.count as i64).into()),
                "sum" => value_to_rmpv(&accum.sum_value()?),
                "avg" => value_to_rmpv(&accum.avg_value()?),
                "min" => extreme_value(accum.min(), kind)?,
                "max" => extreme_value(accum.max(), kind)?,
                "first" => extreme_value(accum.first(), kind)?,
                "last" => extreme_value(accum.last(), kind)?,
                // The planner sends only `ts_stddev` here: the population
                // form, NULL for fewer than 2 values.
                "ts_stddev" if accum.count >= 2 => rmpv::Value::F64(accum.stddev_population()),
                "ts_stddev" => rmpv::Value::Nil,
                other => {
                    return Err(crate::Error::Internal {
                        detail: format!("timeseries grouped aggregate '{other}' has no encoding"),
                    });
                }
            };
            fields.push((rmpv::Value::String(agg_key.as_str().into()), val));
        }

        rows.push(rmpv::Value::Map(fields));
    }

    // HAVING filters the finalized group rows before sort and limit.
    if !having.is_empty() {
        let mut kept = Vec::with_capacity(rows.len());
        for row in rows {
            let mut bytes = Vec::new();
            rmpv::encode::write_value(&mut bytes, &row).map_err(|e| crate::Error::Codec {
                detail: format!("HAVING row encode: {e}"),
            })?;
            if crate::bridge::scan_filter::ScanFilter::all_match_binary(having, &bytes, crs)? {
                kept.push(row);
            }
        }
        rows = kept;
    }

    // A DECIMAL cell is its text in a row: a key over a decimal GROUP BY
    // column, over SUM / AVG / MIN / MAX / FIRST / LAST of a decimal column,
    // or over AVG of an integer column (a numeric, as in PostgreSQL), orders
    // by value.
    let decimal_keys: Vec<bool> = sort_keys
        .iter()
        .map(|key| {
            key.as_column().is_some_and(|field| {
                let grouped = group_by.iter().enumerate().any(|(i, name)| {
                    name == field && group_key_kinds.get(i) == Some(&TsGroupKeyKind::Decimal)
                });
                let aggregated = agg_keys.iter().enumerate().any(|(j, name)| {
                    let kind = aggregate_kinds.get(j);
                    let op = aggregates[j].0.as_str();
                    name == field
                        && ((kind == Some(&TsGroupKeyKind::Decimal)
                            && matches!(op, "sum" | "avg" | "min" | "max" | "first" | "last"))
                            || (kind == Some(&TsGroupKeyKind::Integer) && op == "avg"))
                });
                grouped || aggregated
            })
        })
        .collect();
    super::sort::sort_rows_with(&mut rows, sort_keys, &decimal_keys, crs)?;
    rows.truncate(limit);
    // HAVING and the sort keys read the encoded keys. The output names are
    // applied last.
    let rows: Vec<rmpv::Value> = rows
        .into_iter()
        .map(|row| select_output_columns(row, output_columns))
        .collect();

    let array = rmpv::Value::Array(rows);
    let mut buf = Vec::new();
    rmpv::encode::write_value(&mut buf, &array).map_err(|e| crate::Error::Codec {
        detail: format!("grouped timeseries result encode: {e}"),
    })?;
    Ok(buf)
}

#[cfg(test)]
#[path = "encode_tests.rs"]
mod tests;
