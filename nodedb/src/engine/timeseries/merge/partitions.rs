// SPDX-License-Identifier: BUSL-1.1

//! The rows of several sealed partitions of one collection, combined into the
//! rows of one partition.
//!
//! A merge moves rows and never changes them. The result holds exactly the
//! rows of its sources:
//!
//! - **Schema.** The union of the source schemas: the first source's columns
//!   in its order, then every column a later source adds. A cell a source
//!   has no column for takes the null its type stores in a memtable (NaN,
//!   the null symbol, 0), the way a column added by schema evolution
//!   backfills older rows.
//! - **Symbols.** One dictionary per symbol column, the union of the
//!   sources' dictionaries, with no cardinality cap: the tag cap bounds one
//!   memtable generation, not a partition.
//! - **Order.** Rows are sorted by time with a stable sort over the sources
//!   in the order given, so rows with equal timestamps keep that order.
//! - **Identity.** `interval_ms` is the sources' common interval. The WAL
//!   LSN is the highest of the sources'. `max_system_ts` is the highest of
//!   the sources'.
//!
//! Sources that cannot combine without changing a row (different time
//! columns, a column whose type differs, different intervals) are refused
//! as [`MergeOutcome::Incompatible`]; the caller leaves them unmerged.

use std::collections::HashMap;

use nodedb_types::timeseries::{PartitionMeta, SymbolDictionary};

use super::incompatibility::MergeIncompatibility;
use crate::engine::timeseries::columnar_memtable::{
    ColumnData, ColumnType, ColumnarDrainResult, ColumnarSchema, NULL_SYMBOL_ID,
};

/// One source partition, read whole.
pub struct MergeSource {
    pub schema: ColumnarSchema,
    /// One column per schema column, in schema order.
    pub columns: Vec<ColumnData>,
    /// Dictionary of each symbol column that has one, by column index.
    pub symbol_dicts: HashMap<usize, SymbolDictionary>,
    pub meta: PartitionMeta,
}

/// The combined rows, ready for the partition writer.
pub struct MergedPartition {
    pub drain: ColumnarDrainResult,
    pub interval_ms: u64,
    pub last_flushed_wal_lsn: u64,
}

/// What a merge of a group produced.
pub enum MergeOutcome {
    Merged(MergedPartition),
    /// The sources cannot combine without changing a row.
    Incompatible(MergeIncompatibility),
}

/// Combine `sources`, in the order given, into one partition's rows.
///
/// `Err` is corruption: a column whose length is not the partition's row
/// count, a symbol id no dictionary holds, or a symbol dictionary that
/// reached the id space.
pub fn merge_sources(sources: Vec<MergeSource>) -> crate::Result<MergeOutcome> {
    let Some(first) = sources.first() else {
        return Ok(MergeOutcome::Incompatible(MergeIncompatibility::NoSources));
    };
    let interval_ms = first.meta.interval_ms;
    if let Some(other) = sources.iter().find(|s| s.meta.interval_ms != interval_ms) {
        return Ok(MergeOutcome::Incompatible(
            MergeIncompatibility::IntervalsDiffer {
                first_ms: interval_ms,
                other_ms: other.meta.interval_ms,
            },
        ));
    }
    let schemas: Vec<&ColumnarSchema> = sources.iter().map(|s| &s.schema).collect();
    let schema = match union_schema(&schemas) {
        Ok(schema) => schema,
        Err(reason) => return Ok(MergeOutcome::Incompatible(reason)),
    };

    let mut columns: Vec<ColumnData> = schema
        .columns
        .iter()
        .map(|(_, ty)| empty_column(*ty))
        .collect();
    let mut symbol_dicts: HashMap<usize, SymbolDictionary> = schema
        .columns
        .iter()
        .enumerate()
        .filter(|(_, (_, ty))| ty.is_dictionary())
        .map(|(i, _)| (i, SymbolDictionary::new()))
        .collect();

    let mut row_count = 0u64;
    let mut min_ts = i64::MAX;
    let mut max_ts = i64::MIN;
    let mut max_system_ts = 0i64;
    let mut last_flushed_wal_lsn = 0u64;

    for source in &sources {
        let rows = usize::try_from(source.meta.row_count).map_err(|_| {
            corrupt(format!(
                "a partition row count {} does not fit this platform",
                source.meta.row_count
            ))
        })?;
        if source.columns.len() != source.schema.columns.len() {
            return Err(corrupt(format!(
                "a partition holds {} columns and its schema names {}",
                source.columns.len(),
                source.schema.columns.len()
            )));
        }
        for (j, (name, ty)) in schema.columns.iter().enumerate() {
            let Some(src_idx) = source.schema.columns.iter().position(|(n, _)| n == name) else {
                push_nulls(&mut columns[j], rows);
                continue;
            };
            let data = &source.columns[src_idx];
            if data.len() != rows {
                return Err(corrupt(format!(
                    "column '{name}' holds {} rows and its partition {rows}",
                    data.len()
                )));
            }
            if ty.is_dictionary() {
                let dict = symbol_dicts.get_mut(&j).ok_or_else(|| {
                    corrupt(format!("symbol column '{name}' has no merged dictionary"))
                })?;
                let remapped = remap_symbols(name, data, source.symbol_dicts.get(&src_idx), dict)?;
                append(&mut columns[j], &remapped, name)?;
            } else {
                append(&mut columns[j], data, name)?;
            }
        }
        row_count += source.meta.row_count;
        min_ts = min_ts.min(source.meta.min_ts);
        max_ts = max_ts.max(source.meta.max_ts);
        max_system_ts = max_system_ts.max(source.meta.max_system_ts);
        last_flushed_wal_lsn = last_flushed_wal_lsn.max(source.meta.last_flushed_wal_lsn);
    }

    sort_by_time(&mut columns, schema.timestamp_idx)?;

    Ok(MergeOutcome::Merged(MergedPartition {
        drain: ColumnarDrainResult {
            columns,
            schema,
            symbol_dicts,
            row_count,
            min_ts,
            max_ts,
            max_system_ts,
            series_row_counts: HashMap::new(),
        },
        interval_ms,
        last_flushed_wal_lsn,
    }))
}

/// Why partitions with these schemas do not combine, or `None` when they
/// do. A caller checks this on the schemas alone before it reads columns.
pub fn schema_incompatibility(schemas: &[&ColumnarSchema]) -> Option<MergeIncompatibility> {
    union_schema(schemas).err()
}

/// The union of the source schemas, or why the sources do not combine.
fn union_schema(schemas: &[&ColumnarSchema]) -> Result<ColumnarSchema, MergeIncompatibility> {
    let Some((first, rest)) = schemas.split_first() else {
        return Err(MergeIncompatibility::NoSources);
    };
    let time_name = time_column(first)?;
    let mut columns = first.columns.clone();
    let mut codecs: Vec<nodedb_codec::ColumnCodec> =
        (0..first.columns.len()).map(|i| first.codec(i)).collect();
    for schema in rest {
        let name = time_column(schema)?;
        if name != time_name {
            return Err(MergeIncompatibility::TimeColumnsDiffer {
                first: time_name.to_string(),
                other: name.to_string(),
            });
        }
        for (i, (col, ty)) in schema.columns.iter().enumerate() {
            match columns.iter().find(|(n, _)| n == col) {
                Some((_, held)) if held != ty => {
                    return Err(MergeIncompatibility::ColumnTypesDiffer {
                        column: col.clone(),
                        first: *held,
                        other: *ty,
                    });
                }
                Some(_) => {}
                None => {
                    columns.push((col.clone(), *ty));
                    codecs.push(schema.codec(i));
                }
            }
        }
    }
    Ok(ColumnarSchema {
        columns,
        timestamp_idx: first.timestamp_idx,
        codecs,
    })
}

/// The name of `schema`'s time column.
fn time_column(schema: &ColumnarSchema) -> Result<&str, MergeIncompatibility> {
    match schema.columns.get(schema.timestamp_idx) {
        Some((name, ty)) if ty.is_time() => Ok(name.as_str()),
        _ => Err(MergeIncompatibility::NoTimeColumn),
    }
}

fn empty_column(ty: ColumnType) -> ColumnData {
    ColumnData::nulls(ty, 0)
}

/// Append `rows` nulls, as a memtable backfills a column it gains.
fn push_nulls(column: &mut ColumnData, rows: usize) {
    match column {
        ColumnData::Timestamp(v) | ColumnData::Int64(v) => v.extend(std::iter::repeat_n(0, rows)),
        ColumnData::Float64(v) => v.extend(std::iter::repeat_n(f64::NAN, rows)),
        ColumnData::Symbol(v) => v.extend(std::iter::repeat_n(NULL_SYMBOL_ID, rows)),
        ColumnData::DictEncoded { ids, valid, .. } => {
            ids.extend(std::iter::repeat_n(NULL_SYMBOL_ID, rows));
            valid.extend(std::iter::repeat_n(false, rows));
        }
        ColumnData::Decimal(v) => v.extend(std::iter::repeat_n(None, rows)),
        ColumnData::Uuid(v) => v.extend(std::iter::repeat_n(None, rows)),
        ColumnData::Bool(v) => v.extend(std::iter::repeat_n(None, rows)),
    }
}

/// Append `data` to `column`. The two must hold the same type.
fn append(column: &mut ColumnData, data: &ColumnData, name: &str) -> crate::Result<()> {
    match (column, data) {
        (ColumnData::Timestamp(a), ColumnData::Timestamp(b))
        | (ColumnData::Int64(a), ColumnData::Int64(b)) => a.extend_from_slice(b),
        (ColumnData::Float64(a), ColumnData::Float64(b)) => a.extend_from_slice(b),
        (ColumnData::Symbol(a), ColumnData::Symbol(b)) => a.extend_from_slice(b),
        (ColumnData::Decimal(a), ColumnData::Decimal(b)) => a.extend_from_slice(b),
        (ColumnData::Uuid(a), ColumnData::Uuid(b)) => a.extend_from_slice(b),
        (ColumnData::Bool(a), ColumnData::Bool(b)) => a.extend_from_slice(b),
        _ => {
            return Err(corrupt(format!(
                "column '{name}' read back in a form its schema type does not store"
            )));
        }
    }
    Ok(())
}

/// The ids of a source symbol column, renumbered into `merged`.
fn remap_symbols(
    name: &str,
    data: &ColumnData,
    source_dict: Option<&SymbolDictionary>,
    merged: &mut SymbolDictionary,
) -> crate::Result<ColumnData> {
    let ColumnData::Symbol(ids) = data else {
        return Err(corrupt(format!(
            "symbol column '{name}' read back in a form a symbol column does not store"
        )));
    };
    // The id space stops below the null id, so no symbol takes it.
    let remap = match source_dict {
        Some(dict) => merged.merge(dict, NULL_SYMBOL_ID),
        None => Vec::new(),
    };
    if remap.contains(&NULL_SYMBOL_ID) {
        return Err(crate::Error::Storage {
            engine: "timeseries".into(),
            detail: format!("merge: symbol column '{name}' reached the symbol id space"),
        });
    }
    let mut out = Vec::with_capacity(ids.len());
    for &id in ids {
        if id == NULL_SYMBOL_ID {
            out.push(NULL_SYMBOL_ID);
            continue;
        }
        let mapped = remap.get(id as usize).copied().ok_or_else(|| {
            corrupt(format!(
                "symbol column '{name}' holds id {id}, which its dictionary does not"
            ))
        })?;
        out.push(mapped);
    }
    Ok(ColumnData::Symbol(out))
}

/// Sort every column by the time column, stably.
fn sort_by_time(columns: &mut [ColumnData], time_idx: usize) -> crate::Result<()> {
    let order: Vec<usize> = {
        let Some(ColumnData::Timestamp(times)) = columns.get(time_idx) else {
            return Err(corrupt("the time column read back as no time column"));
        };
        let mut order: Vec<usize> = (0..times.len()).collect();
        order.sort_by_key(|&i| times[i]);
        order
    };
    for column in columns.iter_mut() {
        permute(column, &order);
    }
    Ok(())
}

fn permute(column: &mut ColumnData, order: &[usize]) {
    fn apply<T: Copy>(values: &mut Vec<T>, order: &[usize]) {
        *values = order.iter().map(|&i| values[i]).collect();
    }
    match column {
        ColumnData::Timestamp(v) | ColumnData::Int64(v) => apply(v, order),
        ColumnData::Float64(v) => apply(v, order),
        ColumnData::Symbol(v) => apply(v, order),
        ColumnData::DictEncoded { ids, valid, .. } => {
            apply(ids, order);
            apply(valid, order);
        }
        ColumnData::Decimal(v) => apply(v, order),
        ColumnData::Uuid(v) => apply(v, order),
        ColumnData::Bool(v) => apply(v, order),
    }
}

fn corrupt(detail: impl std::fmt::Display) -> crate::Error {
    crate::Error::SegmentCorrupted {
        detail: format!("timeseries merge: {detail}"),
    }
}

#[cfg(test)]
#[path = "partitions_tests.rs"]
mod tests;
