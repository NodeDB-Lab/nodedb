// SPDX-License-Identifier: BUSL-1.1

//! Columns a timeseries partition or memtable predates.
//!
//! Each partition stores the columns its memtable held when it flushed.
//! `ALTER ... ADD COLUMN` adds a column later, so a partition written before
//! the ALTER does not hold it. Every read widens such a partition with the
//! column, and every one of its rows holds the column's backfill: the DEFAULT
//! the ALTER evaluated, or the column type's NULL cell. A live memtable takes
//! the column the same way. No partition is rewritten.

use std::collections::HashMap;

use nodedb_types::timeseries::SymbolDictionary;

use super::columnar_memtable::{
    ColumnData, ColumnType, ColumnValue, ColumnarSchema, NULL_SYMBOL_ID,
};

/// One column `ALTER ... ADD COLUMN` added to a timeseries collection.
#[derive(Debug, Clone, PartialEq)]
pub struct AddedTsColumn {
    pub name: String,
    /// The type the memtable stores the column as, from its declared type.
    pub col_type: ColumnType,
    /// The cell every row stored before the column existed holds.
    pub fill: ColumnValue,
}

/// The added column `name`, declared as `declared_type`, typed as the
/// memtable stores it, with `backfill` as the cell every older row holds.
///
/// A NULL backfill fills the type's NULL cell. `BadRequest` names the
/// column and its stored type when `backfill` does not fit that type.
/// The `ALTER` gate runs this before the catalog entry commits, and the
/// register that follows runs the same rule, so the register never refuses.
pub fn added_ts_column(
    name: &str,
    declared_type: &str,
    backfill: &nodedb_types::Value,
) -> crate::Result<AddedTsColumn> {
    let col_type = super::declared_type::memtable_column_type(declared_type, false);
    let fill = match backfill {
        nodedb_types::Value::Null => super::resolved_ingest::empty_value(col_type),
        value => super::value_cell::value_cell(name, col_type, value)?,
    };
    filled_column(name, col_type, &fill, 1)?;
    Ok(AddedTsColumn {
        name: name.to_string(),
        col_type,
        fill,
    })
}

/// Whether a column of `col_type` stores a NULL cell. An integer or time
/// column has none: its empty cell is `0`.
pub fn holds_null(col_type: ColumnType) -> bool {
    super::resolved_ingest::empty_value(col_type) == ColumnValue::Null
}

/// A column of `rows` cells of `col_type` that each hold `fill`, with the
/// dictionary a symbol or text column reads its ids from.
///
/// `Internal` when `fill` is not a cell of `col_type`: the added column's
/// backfill and its declared type disagree.
pub fn filled_column(
    name: &str,
    col_type: ColumnType,
    fill: &ColumnValue,
    rows: usize,
) -> crate::Result<(ColumnData, Option<SymbolDictionary>)> {
    let dictionary = col_type.is_dictionary().then(SymbolDictionary::new);
    let data = match (fill, col_type) {
        (ColumnValue::Null, _) => ColumnData::nulls(col_type, rows),
        (ColumnValue::Timestamp(ms), ColumnType::Timestamp(_)) => {
            ColumnData::Timestamp(vec![*ms; rows])
        }
        (ColumnValue::Float64(f), ColumnType::Float64) => ColumnData::Float64(vec![*f; rows]),
        (ColumnValue::Int64(n), ColumnType::Int64) => ColumnData::Int64(vec![*n; rows]),
        (ColumnValue::Symbol(text), ColumnType::Symbol | ColumnType::Text) => {
            let mut dict = SymbolDictionary::new();
            let id = dict
                .resolve(text, NULL_SYMBOL_ID)
                .ok_or_else(|| mismatch(name, col_type))?;
            return Ok((ColumnData::Symbol(vec![id; rows]), Some(dict)));
        }
        (ColumnValue::Decimal(bytes), ColumnType::Decimal(_)) => {
            ColumnData::Decimal(vec![Some(rust_decimal::Decimal::deserialize(*bytes)); rows])
        }
        (ColumnValue::Uuid(bytes), ColumnType::Uuid) => ColumnData::Uuid(vec![Some(*bytes); rows]),
        (ColumnValue::Bool(b), ColumnType::Bool) => ColumnData::Bool(vec![Some(*b); rows]),
        (
            ColumnValue::Timestamp(_)
            | ColumnValue::Float64(_)
            | ColumnValue::Int64(_)
            | ColumnValue::Symbol(_)
            | ColumnValue::Decimal(_)
            | ColumnValue::Uuid(_)
            | ColumnValue::Bool(_),
            _,
        ) => return Err(mismatch(name, col_type)),
    };
    Ok((data, dictionary))
}

/// Append to one read partition every column of `added` it does not hold.
///
/// `schema`, `columns` and `sym_dicts` are the partition's schema, its
/// columns in schema order, and the dictionary of each dictionary column by
/// index. `rows` is the partition's row count. Each appended column holds its
/// fill in every row.
pub fn widen_partition(
    schema: &mut ColumnarSchema,
    columns: &mut Vec<Option<ColumnData>>,
    sym_dicts: &mut HashMap<usize, SymbolDictionary>,
    rows: usize,
    added: &[AddedTsColumn],
) -> crate::Result<()> {
    let lacking = added_lacking(schema, added);
    push_filled(columns, sym_dicts, rows, &lacking)?;
    for column in lacking {
        schema.columns.push((column.name.clone(), column.col_type));
        schema.codecs.push(nodedb_codec::ColumnCodec::Auto);
    }
    Ok(())
}

/// The columns of `added` that `schema` does not hold, in order.
pub fn added_lacking<'a>(
    schema: &ColumnarSchema,
    added: &'a [AddedTsColumn],
) -> Vec<&'a AddedTsColumn> {
    added
        .iter()
        .filter(|column| !schema.columns.iter().any(|(name, _)| *name == column.name))
        .collect()
}

/// Append one filled column of `rows` cells per entry of `lacking` to
/// `columns`, and each dictionary under the index its column takes.
pub fn push_filled(
    columns: &mut Vec<Option<ColumnData>>,
    sym_dicts: &mut HashMap<usize, SymbolDictionary>,
    rows: usize,
    lacking: &[&AddedTsColumn],
) -> crate::Result<()> {
    for column in lacking {
        let (data, dictionary) = filled_column(&column.name, column.col_type, &column.fill, rows)?;
        if let Some(dict) = dictionary {
            sym_dicts.insert(columns.len(), dict);
        }
        columns.push(Some(data));
    }
    Ok(())
}

fn mismatch(name: &str, col_type: ColumnType) -> crate::Error {
    crate::Error::Internal {
        detail: format!(
            "timeseries column '{name}': its backfill is not a cell of its declared type \
             {col_type:?}"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::super::columnar_memtable::TimeKind;
    use super::*;

    const MILLIS: ColumnType = ColumnType::Timestamp(TimeKind::Millis);

    fn partition_schema() -> ColumnarSchema {
        ColumnarSchema {
            columns: vec![
                ("timestamp".into(), MILLIS),
                ("cpu".into(), ColumnType::Float64),
            ],
            timestamp_idx: 0,
            codecs: vec![nodedb_codec::ColumnCodec::Auto; 2],
        }
    }

    #[test]
    fn a_partition_takes_each_added_column_with_its_fill() {
        let mut schema = partition_schema();
        let mut columns = vec![
            Some(ColumnData::Timestamp(vec![1000, 2000])),
            Some(ColumnData::Float64(vec![0.5, 0.7])),
        ];
        let mut dicts = HashMap::new();
        let added = [
            AddedTsColumn {
                name: "level".into(),
                col_type: ColumnType::Int64,
                fill: ColumnValue::Int64(5),
            },
            AddedTsColumn {
                name: "zone".into(),
                col_type: ColumnType::Text,
                fill: ColumnValue::Symbol("north".into()),
            },
            AddedTsColumn {
                name: "note".into(),
                col_type: ColumnType::Text,
                fill: ColumnValue::Null,
            },
        ];
        widen_partition(&mut schema, &mut columns, &mut dicts, 2, &added).expect("widens");

        assert_eq!(schema.columns.len(), 5);
        assert_eq!(schema.codecs.len(), 5);
        assert!(matches!(&columns[2], Some(ColumnData::Int64(v)) if v == &vec![5, 5]));
        let Some(ColumnData::Symbol(ids)) = &columns[3] else {
            panic!("zone is a symbol column");
        };
        let dict = dicts.get(&3).expect("zone has a dictionary");
        assert!(ids.iter().all(|id| dict.get(*id) == Some("north")));
        let Some(ColumnData::Symbol(nulls)) = &columns[4] else {
            panic!("note is a symbol column");
        };
        assert!(nulls.iter().all(|id| *id == NULL_SYMBOL_ID));
    }

    #[test]
    fn a_column_the_partition_holds_is_left_as_stored() {
        let mut schema = partition_schema();
        let mut columns = vec![
            Some(ColumnData::Timestamp(vec![1000])),
            Some(ColumnData::Float64(vec![0.5])),
        ];
        let added = [AddedTsColumn {
            name: "cpu".into(),
            col_type: ColumnType::Float64,
            fill: ColumnValue::Float64(9.0),
        }];
        widen_partition(&mut schema, &mut columns, &mut HashMap::new(), 1, &added).expect("widens");
        assert_eq!(schema.columns.len(), 2);
        assert!(matches!(&columns[1], Some(ColumnData::Float64(v)) if v == &vec![0.5]));
    }

    #[test]
    fn a_fill_of_another_type_is_refused() {
        assert!(filled_column("cpu", ColumnType::Float64, &ColumnValue::Bool(true), 3).is_err());
    }
}
