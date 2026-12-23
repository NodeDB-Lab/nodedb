// SPDX-License-Identifier: BUSL-1.1

//! Integer key parts for the GROUP BY columns a `u64` cannot hold.
//!
//! A grouping strategy packs each GROUP BY cell into one `u64` part. A
//! decimal or a UUID is 128 bits. An integer, float or time column that holds
//! a NULL needs one key more than a `u64` has. One source interns each such
//! column first: every distinct value gets a dense code, and the code is the
//! part. A NULL has the code no value has, so it groups apart from `0`. Equal
//! decimals of different scales (`1.5`, `1.50`) share one code. The source
//! keeps one representative value per code, which the key resolves back to
//! ([`super::strategies::keys::key_cells`]).
//!
//! A code is local to its source. The typed key it resolves to is what the
//! merge across sources compares, as for a symbol id.

use std::collections::HashMap;

use super::super::columnar_memtable::{Cells, ColumnData};
use super::types::ResolvedSchema;

/// The code a NULL cell packs as. No value has it.
pub(super) const NULL_CODE: i64 = -1;

/// The per-row codes of one interned GROUP BY column.
pub(super) struct ExactKeyCodes {
    /// The GROUP BY position the codes key.
    position: usize,
    /// One code per row, as `ColumnData::Int64`. NULL is [`NULL_CODE`].
    codes: ColumnData,
}

/// Intern every DECIMAL and UUID GROUP BY column of one source, and every
/// integer, float or time one that holds a NULL.
///
/// Stores each column's representatives in `resolved.group_reps` and returns
/// the codes, which [`point_group_columns_at_codes`] then makes the column the
/// strategies read. A column the source holds no data for is left as it is:
/// every row of it is NULL.
pub(super) fn intern_exact_group_columns(
    resolved: &mut ResolvedSchema,
    columns: &[Option<&ColumnData>],
) -> Vec<ExactKeyCodes> {
    let mut out = Vec::new();
    for (position, &(col_idx, _)) in resolved.group_cols.iter().enumerate() {
        let Some(data) = columns.get(col_idx).copied().flatten() else {
            continue;
        };
        let (codes, reps) = match data {
            ColumnData::Decimal(cells) => {
                let (codes, reps) = intern(cells.iter().map(|cell| cell.map(decimal_identity)));
                (codes, ColumnData::Decimal(reps))
            }
            ColumnData::Uuid(cells) => {
                let (codes, reps) = intern(cells.iter().map(|cell| cell.map(|b| (b, b))));
                (codes, ColumnData::Uuid(reps))
            }
            ColumnData::Int64(cells) if cells.valid().is_some() => {
                let (codes, reps) = intern(cells.iter().map(|cell| cell.map(int_identity)));
                (codes, ColumnData::Int64(present(reps)))
            }
            ColumnData::Timestamp(cells) if cells.valid().is_some() => {
                let (codes, reps) = intern(cells.iter().map(|cell| cell.map(int_identity)));
                (codes, ColumnData::Timestamp(present(reps)))
            }
            ColumnData::Float64(cells) if cells.valid().is_some() => {
                let (codes, reps) = intern(cells.iter().map(|cell| cell.map(float_identity)));
                (codes, ColumnData::Float64(present(reps)))
            }
            _ => continue,
        };
        resolved.group_reps.insert(position, reps);
        out.push(ExactKeyCodes {
            position,
            codes: ColumnData::Int64(codes.into()),
        });
    }
    out
}

/// Point each interned GROUP BY column at its codes: the codes join
/// `columns` after the source's own columns, and the group column reads
/// them. Aggregates and filters keep reading the stored column.
pub(super) fn point_group_columns_at_codes<'a>(
    resolved: &mut ResolvedSchema,
    columns: &mut Vec<Option<&'a ColumnData>>,
    codes: &'a [ExactKeyCodes],
) {
    for interned in codes {
        resolved.group_cols[interned.position].0 = columns.len();
        columns.push(Some(&interned.codes));
    }
}

/// A decimal's identity, its normalized form, and its representative, the
/// decimal itself: a group keeps the scale of its first-seen key.
fn decimal_identity(d: rust_decimal::Decimal) -> ([u8; 16], rust_decimal::Decimal) {
    (d.normalize().serialize(), d)
}

fn int_identity(n: i64) -> ([u8; 16], i64) {
    (i128::from(n).to_le_bytes(), n)
}

/// A float's identity is its bits, as [`GroupCell::float`] keys it: `-0.0` and
/// `0.0` differ, and every NaN is one key.
///
/// [`GroupCell::float`]: super::group_key::GroupCell::float
fn float_identity(x: f64) -> ([u8; 16], f64) {
    let x = if x.is_nan() { f64::NAN } else { x };
    (u128::from(x.to_bits()).to_le_bytes(), x)
}

/// The representatives as column cells.
fn present<T: Copy + Default>(reps: Vec<Option<T>>) -> Cells<T> {
    let mut cells = Cells::with_capacity(reps.len());
    for rep in reps {
        cells.push(rep);
    }
    cells
}

/// Dense codes for `cells`, each `(identity, representative)`, and the
/// representative of each code. A `None` cell is [`NULL_CODE`].
fn intern<R: Copy>(
    cells: impl Iterator<Item = Option<([u8; 16], R)>>,
) -> (Vec<i64>, Vec<Option<R>>) {
    let mut by_identity: HashMap<[u8; 16], i64> = HashMap::new();
    let mut reps: Vec<Option<R>> = Vec::new();
    let codes = cells
        .map(|cell| match cell {
            None => NULL_CODE,
            Some((identity, rep)) => *by_identity.entry(identity).or_insert_with(|| {
                reps.push(Some(rep));
                (reps.len() - 1) as i64
            }),
        })
        .collect();
    (codes, reps)
}

#[cfg(test)]
#[path = "exact_keys_tests.rs"]
mod tests;
