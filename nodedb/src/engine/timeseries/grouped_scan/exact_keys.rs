// SPDX-License-Identifier: BUSL-1.1

//! Integer key parts for DECIMAL and UUID GROUP BY columns.
//!
//! A grouping strategy packs each GROUP BY cell into one `u64` part. A
//! decimal or a UUID is 128 bits, so one source interns each column first:
//! every distinct value gets a dense code, and the code is the part. Equal
//! decimals of different scales (`1.5`, `1.50`) share one code. The source
//! keeps one representative value per code, which the key resolves back to
//! ([`super::strategies::keys::key_cells`]).
//!
//! A code is local to its source. The typed key it resolves to is what the
//! merge across sources compares, as for a symbol id.

use std::collections::HashMap;

use super::super::columnar_memtable::{ColumnData, ColumnType};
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

/// Intern every DECIMAL and UUID GROUP BY column of one source.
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
    for (position, &(col_idx, ty)) in resolved.group_cols.iter().enumerate() {
        if !matches!(ty, ColumnType::Decimal(_) | ColumnType::Uuid) {
            continue;
        }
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
            _ => continue,
        };
        resolved.group_reps.insert(position, reps);
        out.push(ExactKeyCodes {
            position,
            codes: ColumnData::Int64(codes),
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
