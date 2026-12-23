// SPDX-License-Identifier: BUSL-1.1

//! The typed key of one group in a grouped timeseries aggregate.
//!
//! A key holds cell values, never symbol IDs: each memtable drain and each
//! partition carries its own symbol dictionary, so one ID names different
//! tags in two sources. A NULL cell is [`GroupCell::Null`], distinct from
//! every value, the empty string included.

use nodedb_types::timeseries::SymbolDictionary;

pub use crate::engine::timeseries::continuous_agg::GroupCell;

use super::super::columnar_memtable::{ColumnData, ColumnType};

/// The key of one group: its time bucket when the query buckets, then one
/// cell per GROUP BY column in GROUP BY order.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct GroupKey {
    /// The bucket start in milliseconds. `None` when the query has no time
    /// bucket.
    pub bucket: Option<i64>,
    pub cells: Vec<GroupCell>,
}

/// The key cell of one packed GROUP BY part.
///
/// `present` is false when the source holds no data for the column: every
/// row of that source is NULL in it. A symbol the dictionary does not hold,
/// the NULL symbol ID among them, is NULL. With `reps`, the part is an
/// interned code: `reps` holds the value of each code, and a code it does not
/// hold is NULL ([`super::exact_keys`]). A number or time column that holds
/// NULL is always interned, so its bare part is never NULL. A BOOLEAN part is
/// `0` false, `1` true, anything else NULL.
pub(super) fn key_cell(
    ty: ColumnType,
    part: u64,
    present: bool,
    dict: Option<&SymbolDictionary>,
    reps: Option<&ColumnData>,
) -> GroupCell {
    if !present {
        return GroupCell::Null;
    }
    if let Some(reps) = reps {
        return usize::try_from(part).map_or(GroupCell::Null, |code| {
            GroupCell::of(Some(reps), None, code)
        });
    }
    match ty {
        ColumnType::Decimal(_) | ColumnType::Uuid => GroupCell::Null,
        ColumnType::Bool => match part {
            0 => GroupCell::Bool(false),
            1 => GroupCell::Bool(true),
            _ => GroupCell::Null,
        },
        ColumnType::Symbol | ColumnType::Text => u32::try_from(part)
            .ok()
            .and_then(|id| dict.and_then(|d| d.get(id)))
            .map_or(GroupCell::Null, |text| GroupCell::Text(text.to_owned())),
        // The packed part is the cell's two's-complement bits.
        ColumnType::Int64 | ColumnType::Timestamp(_) => GroupCell::Int(part as i64),
        ColumnType::Float64 => GroupCell::float(f64::from_bits(part)),
    }
}

#[cfg(test)]
#[path = "group_key_tests.rs"]
mod tests;
