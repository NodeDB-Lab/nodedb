// SPDX-License-Identifier: BUSL-1.1

//! GROUP BY key cell of one aggregate bucket.
//!
//! A key holds the cell value, never a symbol ID. A memtable resets its
//! symbol dictionaries at every flush, and each partition carries its own,
//! so one ID names different tags in two drains.

use nodedb_types::Value;
use nodedb_types::timeseries::SymbolDictionary;

use crate::engine::timeseries::columnar_memtable::ColumnData;

/// One GROUP BY cell of a bucket key.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub enum GroupCell {
    /// No value: an absent column or a NULL cell.
    Null,
    Int(i64),
    /// `f64::to_bits` of the cell. `-0.0` and `0.0` group apart. Every NaN is
    /// one key, apart from NULL.
    Float(u64),
    Text(String),
    /// A decimal. `1.5` and `1.50` are one key, shown as the first seen.
    Decimal(DecimalCell),
    /// A UUID's 16 bytes.
    Uuid([u8; 16]),
    Bool(bool),
}

impl GroupCell {
    /// Key cell of `row` in `column`. `dict` is the column's symbol
    /// dictionary in the same drain or partition.
    pub fn of(column: Option<&ColumnData>, dict: Option<&SymbolDictionary>, row: usize) -> Self {
        match column {
            Some(ColumnData::Symbol(ids)) => ids
                .get(row)
                .and_then(|id| dict.and_then(|d| d.get(*id)))
                .map_or(Self::Null, |s| Self::Text(s.to_owned())),
            Some(ColumnData::DictEncoded {
                ids,
                dictionary,
                valid,
                ..
            }) => {
                if valid.get(row).copied().unwrap_or(false) {
                    ids.get(row)
                        .and_then(|id| dictionary.get(*id as usize))
                        .map_or(Self::Null, |s| Self::Text(s.clone()))
                } else {
                    Self::Null
                }
            }
            Some(ColumnData::Int64(v)) | Some(ColumnData::Timestamp(v)) => {
                v.get(row).flatten().map_or(Self::Null, Self::Int)
            }
            Some(ColumnData::Float64(v)) => v.get(row).flatten().map_or(Self::Null, Self::float),
            Some(ColumnData::Decimal(v)) => v
                .get(row)
                .copied()
                .flatten()
                .map_or(Self::Null, Self::decimal),
            Some(ColumnData::Uuid(v)) => {
                v.get(row).copied().flatten().map_or(Self::Null, Self::Uuid)
            }
            Some(ColumnData::Bool(v)) => {
                v.get(row).copied().flatten().map_or(Self::Null, Self::Bool)
            }
            None => Self::Null,
        }
    }

    /// The key cell of a float.
    pub fn float(x: f64) -> Self {
        Self::Float(if x.is_nan() { f64::NAN } else { x }.to_bits())
    }

    /// The key cell of a decimal. Equal decimals of different scales share
    /// one key, and the cell shows `d` with its own scale.
    pub fn decimal(d: rust_decimal::Decimal) -> Self {
        Self::Decimal(DecimalCell::new(d))
    }

    /// The cell as a value.
    pub fn to_value(&self) -> Value {
        match self {
            Self::Null => Value::Null,
            Self::Int(i) => Value::Integer(*i),
            Self::Float(bits) => Value::Float(f64::from_bits(*bits)),
            Self::Text(s) => Value::String(s.clone()),
            Self::Decimal(cell) => Value::Decimal(cell.shown()),
            Self::Uuid(bytes) => crate::engine::timeseries::row_cells::uuid_value(Some(*bytes)),
            Self::Bool(b) => Value::Bool(*b),
        }
    }
}

/// A decimal GROUP BY cell. Its identity, equality, hash and order, is the
/// normalized value, so `1.5` and `1.50` are one key. It shows the value it
/// was made from with that value's scale: a group keeps the scale of its
/// first-seen key.
#[derive(Debug, Clone, Copy, zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub struct DecimalCell {
    /// `rust_decimal::Decimal::serialize` of the normalized value.
    normalized: [u8; 16],
    /// `rust_decimal::Decimal::serialize` of the value as made.
    shown: [u8; 16],
}

impl DecimalCell {
    pub fn new(d: rust_decimal::Decimal) -> Self {
        Self {
            normalized: d.normalize().serialize(),
            shown: d.serialize(),
        }
    }

    /// The value the cell shows, with the scale it was made with.
    pub fn shown(&self) -> rust_decimal::Decimal {
        rust_decimal::Decimal::deserialize(self.shown)
    }
}

impl PartialEq for DecimalCell {
    fn eq(&self, other: &Self) -> bool {
        self.normalized == other.normalized
    }
}

impl Eq for DecimalCell {}

impl std::hash::Hash for DecimalCell {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.normalized.hash(state);
    }
}

impl PartialOrd for DecimalCell {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for DecimalCell {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.normalized.cmp(&other.normalized)
    }
}

#[cfg(test)]
#[path = "group_tests.rs"]
mod tests;
