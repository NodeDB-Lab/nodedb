// SPDX-License-Identifier: BUSL-1.1

//! Partial state of one source column inside one aggregate bucket.
//!
//! The rule matches the ad-hoc aggregate path:
//!
//! - SUM / AVG total in an [`ExactSum`]: an integer cell adds exactly, a
//!   float cell adds Kahan-compensated.
//! - MIN / MAX keep the original cell, compared exactly by
//!   [`value_replaces`].
//! - FIRST / LAST keep the original cell at the lowest / highest timestamp.
//! - The sketches (HLL, t-digest, top-K) are approximate by definition.
//!
//! Every part merges without loss, so a bucket built from several refreshes,
//! out-of-order flushes, or a lower-tier rollup equals one pass over the rows.

use nodedb_query::ExactSum;
use nodedb_query::window::extremum::value_replaces;
use nodedb_types::Value;
use nodedb_types::approx::{HyperLogLog, SpaceSaving, TDigest};

use super::super::definition::AggFunction;
use crate::util::fnv1a_hash;

/// A cell at its timestamp, for FIRST / LAST.
#[derive(Debug, Clone, PartialEq, zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub struct TimedCell {
    pub ts: i64,
    pub value: Value,
}

/// Partial aggregate state of one source column.
#[derive(Debug, Default, zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub struct ColumnPartial {
    /// The number of present cells added. `COUNT(column)` reads it.
    pub cells: u64,
    /// Exact SUM / AVG state. Its count is the number of cells added.
    pub sum: ExactSum,
    /// Smallest cell, as added.
    pub min: Option<Value>,
    /// Largest cell, as added.
    pub max: Option<Value>,
    /// Cell at the lowest timestamp. An equal timestamp keeps the earlier.
    pub first: Option<TimedCell>,
    /// Cell at the highest timestamp. An equal timestamp keeps the earlier.
    pub last: Option<TimedCell>,
    pub hll: Option<HyperLogLog>,
    pub tdigest: Option<TDigest>,
    pub topk: Option<SpaceSaving>,
}

impl ColumnPartial {
    /// An empty column state feeding the sketches `functions` name.
    pub fn with_sketches(functions: &[AggFunction]) -> Self {
        let mut column = Self::default();
        for function in functions {
            match function {
                AggFunction::CountDistinct if column.hll.is_none() => {
                    column.hll = Some(HyperLogLog::new());
                }
                AggFunction::Percentile(_) if column.tdigest.is_none() => {
                    column.tdigest = Some(TDigest::new());
                }
                AggFunction::TopK(k) if column.topk.is_none() => {
                    column.topk = Some(SpaceSaving::new(*k));
                }
                _ => {}
            }
        }
        column
    }

    /// Add one integer cell at timestamp `ts`, kept exact.
    pub fn add_int(&mut self, ts: i64, v: i64) {
        self.sum.add_i64(v);
        // Distinct integers hash apart even above 2^53, where their `f64`
        // readings collide.
        self.add_cell(
            ts,
            Value::Integer(v),
            fnv1a_hash(&v.to_le_bytes()),
            Some(v as f64),
        );
    }

    /// Add one non-null float cell at timestamp `ts`. A NaN is a value: SUM
    /// and AVG over it are NaN, it sorts above every number, and every NaN
    /// hashes as one value.
    pub fn add_float(&mut self, ts: i64, v: f64) {
        let v = if v.is_nan() { f64::NAN } else { v };
        self.sum.add_f64(v);
        self.add_cell(
            ts,
            Value::Float(v),
            fnv1a_hash(&v.to_bits().to_le_bytes()),
            Some(v),
        );
    }

    /// Add one exact decimal cell at timestamp `ts`. SUM, AVG, MIN, MAX,
    /// FIRST and LAST keep it exact. Equal decimals of different scales hash
    /// as one value in the sketches.
    pub fn add_decimal(&mut self, ts: i64, v: rust_decimal::Decimal) {
        self.sum.add_decimal(v);
        self.add_cell(
            ts,
            Value::Decimal(v),
            fnv1a_hash(&v.normalize().serialize()),
            Some(nodedb_types::decimal_float::decimal_to_f64(v)),
        );
    }

    /// Add one non-null text/symbol cell at timestamp `ts` for distinct/extreme aggregates.
    pub fn add_text(&mut self, ts: i64, v: &str) {
        self.add_cell(
            ts,
            Value::String(v.to_owned()),
            fnv1a_hash(v.as_bytes()),
            None,
        );
    }

    /// Add one non-null UUID cell at timestamp `ts` for distinct/extreme aggregates.
    pub fn add_uuid(&mut self, ts: i64, bytes: [u8; 16]) {
        self.add_cell(
            ts,
            crate::engine::timeseries::row_cells::uuid_value(Some(bytes)),
            fnv1a_hash(&bytes),
            None,
        );
    }

    /// Add one non-null boolean cell at timestamp `ts` for distinct/extreme aggregates.
    pub fn add_bool(&mut self, ts: i64, v: bool) {
        self.add_cell(ts, Value::Bool(v), fnv1a_hash(&[u8::from(v)]), None);
    }

    /// Feed the sketches and the extremes with one cell. `hash` is its sketch
    /// identity, `reading` its numeric `f64` reading (absent for non-numeric types).
    fn add_cell(&mut self, ts: i64, cell: Value, hash: u64, reading: Option<f64>) {
        self.cells += 1;
        if let Some(hll) = &mut self.hll {
            hll.add(hash);
        }
        if let (Some(td), Some(r)) = (&mut self.tdigest, reading) {
            td.add(r);
        }
        if let Some(ss) = &mut self.topk {
            ss.add(hash);
        }
        if value_replaces(&cell, self.min.as_ref(), false) {
            self.min = Some(cell.clone());
        }
        if value_replaces(&cell, self.max.as_ref(), true) {
            self.max = Some(cell.clone());
        }
        if self.first.as_ref().is_none_or(|f| ts < f.ts) {
            self.first = Some(TimedCell {
                ts,
                value: cell.clone(),
            });
        }
        if self.last.as_ref().is_none_or(|l| ts > l.ts) {
            self.last = Some(TimedCell { ts, value: cell });
        }
    }

    /// Fold `other` into this state without loss.
    pub fn merge(&mut self, other: &ColumnPartial) {
        self.cells += other.cells;
        self.sum.merge(&other.sum);
        if let Some(min) = &other.min
            && value_replaces(min, self.min.as_ref(), false)
        {
            self.min = Some(min.clone());
        }
        if let Some(max) = &other.max
            && value_replaces(max, self.max.as_ref(), true)
        {
            self.max = Some(max.clone());
        }
        if let Some(first) = &other.first
            && self.first.as_ref().is_none_or(|f| first.ts < f.ts)
        {
            self.first = Some(first.clone());
        }
        if let Some(last) = &other.last
            && self.last.as_ref().is_none_or(|l| last.ts > l.ts)
        {
            self.last = Some(last.clone());
        }
        if let (Some(mine), Some(theirs)) = (&mut self.hll, &other.hll) {
            mine.merge(theirs);
        }
        if let (Some(mine), Some(theirs)) = (&mut self.tdigest, &other.tdigest) {
            mine.merge(theirs);
        }
        if let (Some(mine), Some(theirs)) = (&mut self.topk, &other.topk) {
            mine.merge(theirs);
        }
    }
}

#[cfg(test)]
#[path = "column_tests.rs"]
mod tests;
