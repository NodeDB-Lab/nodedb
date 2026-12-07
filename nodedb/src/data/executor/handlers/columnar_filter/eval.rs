// SPDX-License-Identifier: BUSL-1.1

//! Filter evaluation on columnar data vectors.
//!
//! Provides sparse and SIMD-bitmask filter evaluation paths.

use super::ColumnarSource;
use super::dict::{eval_dict_filter_bitmask, eval_dict_filter_sparse};
use crate::bridge::scan_filter::{FilterOp, ScanFilter};
use crate::engine::timeseries::columnar_memtable::{ColumnData, ColumnType, NULL_SYMBOL_ID};
use crate::engine::timeseries::grouped_filter::known_mask;

/// Evaluate filters on a sparse set of row indices (e.g., after time-range pruning).
///
/// Returns a bitmask aligned with `indices` — `mask[i]` is true if
/// `indices[i]` passes all filters. Returns `None` if any filter can't
/// be evaluated on columnar data (caller should fall back to JSON-based
/// evaluation).
pub(crate) fn eval_filters_sparse(
    src: &dyn ColumnarSource,
    filters: &[ScanFilter],
    indices: &[u32],
) -> Option<Vec<bool>> {
    let mut mask = vec![true; indices.len()];

    for f in filters {
        if f.op == FilterOp::MatchAll {
            continue;
        }
        if !f.clauses.is_empty() || f.expr.is_some() {
            return None;
        }

        let (col_pos, col_type, col_data) = src.resolve_column(&f.field)?;

        // DictEncoded intercepts before ColumnType dispatch — the column type
        // may be Symbol but the storage is already dictionary-encoded.
        if let ColumnData::DictEncoded {
            ids,
            dictionary,
            reverse,
            valid,
        } = col_data
        {
            eval_dict_filter_sparse(ids, dictionary, reverse, valid, f, indices, &mut mask)?;
            continue;
        }

        match col_type {
            ColumnType::Float64 => {
                let fv = f.value.as_f64()?;
                if let ColumnData::Float64(vals) = col_data {
                    for (mi, &idx) in indices.iter().enumerate() {
                        if !mask[mi] {
                            continue;
                        }
                        mask[mi] = eval_numeric_f64(vals[idx as usize], f.op.as_str(), fv)?;
                    }
                }
            }
            ColumnType::Int64 => {
                let fv = f.value.as_i64()?;
                if let ColumnData::Int64(vals) = col_data {
                    for (mi, &idx) in indices.iter().enumerate() {
                        if !mask[mi] {
                            continue;
                        }
                        mask[mi] = eval_numeric_i64(vals[idx as usize], f.op.as_str(), fv)?;
                    }
                }
            }
            ColumnType::Timestamp(kind) => {
                let fv = kind.literal_ms(&f.value)?;
                if let ColumnData::Timestamp(vals) = col_data {
                    for (mi, &idx) in indices.iter().enumerate() {
                        if !mask[mi] {
                            continue;
                        }
                        mask[mi] = eval_numeric_i64(vals[idx as usize], f.op.as_str(), fv)?;
                    }
                }
            }
            ColumnType::Symbol | ColumnType::Text => {
                eval_symbol_filter(src, col_pos, col_data, f, indices, &mut mask)?;
            }
            // A decimal, UUID or boolean predicate compares typed values:
            // the caller evaluates it on the decoded row.
            ColumnType::Decimal(_) | ColumnType::Uuid | ColumnType::Bool => return None,
        }
    }

    Some(mask)
}

/// Apply passing indices from a bitmask.
pub(crate) fn apply_mask(indices: &[u32], mask: &[bool]) -> Vec<u32> {
    indices
        .iter()
        .zip(mask.iter())
        .filter(|&(_, pass)| *pass)
        .map(|(idx, _)| *idx)
        .collect()
}

// ---------------------------------------------------------------------------
// SIMD bitmask filter evaluation (Vec<u64>, 1 bit per row)
// ---------------------------------------------------------------------------

/// Evaluate filters on a contiguous row range `0..row_count`, returning a
/// packed `Vec<u64>` bitmask (bit *i* set = row *i* passes all filters).
///
/// Uses SIMD kernels for numeric and symbol equality comparisons.
/// Returns `None` for filter patterns that can't be evaluated (OR clauses,
/// unsupported operators) — caller should fall back to `eval_filters_sparse`.
pub(crate) fn eval_filters_bitmask(
    src: &dyn ColumnarSource,
    filters: &[ScanFilter],
    row_count: usize,
) -> Option<Vec<u64>> {
    use nodedb_query::simd_filter::{self, filter_runtime};

    let rt = filter_runtime();
    let mut mask = simd_filter::bitmask_all(row_count);

    for f in filters {
        if f.op == FilterOp::MatchAll {
            continue;
        }
        if !f.clauses.is_empty() || f.expr.is_some() {
            return None; // OR clauses / expressions not supported in bitmask path
        }

        let (col_pos, col_type, col_data) = src.resolve_column(&f.field)?;

        // DictEncoded: use SIMD eq_u32/ne_u32 on IDs, scalar scan for contains.
        if let ColumnData::DictEncoded {
            ids,
            dictionary,
            reverse,
            valid,
        } = col_data
        {
            let dict_mask =
                eval_dict_filter_bitmask(ids, dictionary, reverse, valid, f, row_count, rt)?;
            mask = simd_filter::bitmask_and(&mask, &dict_mask);
            continue;
        }

        let filter_mask = match col_type {
            ColumnType::Float64 => {
                let fv = f.value.as_f64()?;
                let ColumnData::Float64(vals) = col_data else {
                    return None;
                };
                let slice = &vals[..row_count.min(vals.len())];
                match f.op.as_str() {
                    "gt" => (rt.gt_f64)(slice, fv),
                    "gte" => (rt.gte_f64)(slice, fv),
                    "lt" => (rt.lt_f64)(slice, fv),
                    "lte" => (rt.lte_f64)(slice, fv),
                    // Exact equality: a cell both at least and at most `fv`.
                    "eq" => {
                        let a = (rt.gte_f64)(slice, fv);
                        let b = (rt.lte_f64)(slice, fv);
                        simd_filter::bitmask_and(&a, &b)
                    }
                    // A NaN cell is NULL: neither equal nor unequal. Every
                    // number is at least -inf; NaN is not.
                    "ne" => {
                        let a = (rt.gte_f64)(slice, fv);
                        let b = (rt.lte_f64)(slice, fv);
                        let eq = simd_filter::bitmask_and(&a, &b);
                        let not_null = known_mask(rt, col_data, row_count);
                        simd_filter::bitmask_and(
                            &simd_filter::bitmask_not(&eq, row_count),
                            &not_null,
                        )
                    }
                    _ => return None,
                }
            }
            ColumnType::Int64 => {
                let fv = f.value.as_i64()?;
                let ColumnData::Int64(vals) = col_data else {
                    return None;
                };
                let slice = &vals[..row_count.min(vals.len())];
                match f.op.as_str() {
                    "gt" => (rt.gt_i64)(slice, fv),
                    "gte" => (rt.gte_i64)(slice, fv),
                    "lt" => (rt.lt_i64)(slice, fv),
                    "lte" => (rt.lte_i64)(slice, fv),
                    "eq" => {
                        let a = (rt.gte_i64)(slice, fv);
                        let b = (rt.lte_i64)(slice, fv);
                        simd_filter::bitmask_and(&a, &b)
                    }
                    "ne" => {
                        let a = (rt.gte_i64)(slice, fv);
                        let b = (rt.lte_i64)(slice, fv);
                        let eq = simd_filter::bitmask_and(&a, &b);
                        simd_filter::bitmask_not(&eq, slice.len())
                    }
                    _ => return None,
                }
            }
            ColumnType::Timestamp(kind) => {
                let fv = kind.literal_ms(&f.value)?;
                let ColumnData::Timestamp(vals) = col_data else {
                    return None;
                };
                let slice = &vals[..row_count.min(vals.len())];
                match f.op.as_str() {
                    "gt" => (rt.gt_i64)(slice, fv),
                    "gte" => (rt.gte_i64)(slice, fv),
                    "lt" => (rt.lt_i64)(slice, fv),
                    "lte" => (rt.lte_i64)(slice, fv),
                    "eq" => {
                        let a = (rt.gte_i64)(slice, fv);
                        let b = (rt.lte_i64)(slice, fv);
                        simd_filter::bitmask_and(&a, &b)
                    }
                    "ne" => {
                        let a = (rt.gte_i64)(slice, fv);
                        let b = (rt.lte_i64)(slice, fv);
                        let eq = simd_filter::bitmask_and(&a, &b);
                        simd_filter::bitmask_not(&eq, slice.len())
                    }
                    _ => return None,
                }
            }
            ColumnType::Symbol | ColumnType::Text => {
                let filter_str = f.value.as_str()?;
                let dict = src.symbol_dict(col_pos)?;
                let ColumnData::Symbol(ids) = col_data else {
                    return None;
                };
                let slice = &ids[..row_count.min(ids.len())];
                match f.op.as_str() {
                    "eq" => {
                        if let Some(target_id) = dict.get_id(filter_str) {
                            (rt.eq_u32)(slice, target_id)
                        } else {
                            vec![0u64; simd_filter::words_for(row_count)]
                        }
                    }
                    // A NULL cell is neither equal nor unequal to a value.
                    "ne" => {
                        let not_null = known_mask(rt, col_data, row_count);
                        match dict.get_id(filter_str) {
                            Some(target_id) => {
                                simd_filter::bitmask_and(&(rt.ne_u32)(slice, target_id), &not_null)
                            }
                            None => not_null,
                        }
                    }
                    _ => return None,
                }
            }
            // A decimal, UUID or boolean predicate compares typed values:
            // the caller evaluates it on the decoded row.
            ColumnType::Decimal(_) | ColumnType::Uuid | ColumnType::Bool => return None,
        };

        mask = simd_filter::bitmask_and(&mask, &filter_mask);
    }

    Some(mask)
}

#[inline]
fn eval_numeric_f64(v: f64, op: &str, fv: f64) -> Option<bool> {
    Some(match op {
        "gt" => v > fv,
        "gte" => v >= fv,
        "lt" => v < fv,
        "lte" => v <= fv,
        "eq" => v == fv,
        // A NaN cell is NULL: neither equal nor unequal.
        "ne" => !v.is_nan() && v != fv,
        _ => return None,
    })
}

#[inline]
fn eval_numeric_i64(v: i64, op: &str, fv: i64) -> Option<bool> {
    Some(match op {
        "gt" => v > fv,
        "gte" => v >= fv,
        "lt" => v < fv,
        "lte" => v <= fv,
        "eq" => v == fv,
        "ne" => v != fv,
        _ => return None,
    })
}

fn eval_symbol_filter(
    src: &dyn ColumnarSource,
    col_pos: usize,
    col_data: &ColumnData,
    f: &ScanFilter,
    indices: &[u32],
    mask: &mut [bool],
) -> Option<()> {
    let filter_str = f.value.as_str()?;
    let dict = src.symbol_dict(col_pos)?;
    let ColumnData::Symbol(ids) = col_data else {
        return None;
    };

    match f.op.as_str() {
        "eq" => {
            if let Some(target_id) = dict.get_id(filter_str) {
                for (mi, &idx) in indices.iter().enumerate() {
                    if mask[mi] {
                        mask[mi] = ids[idx as usize] == target_id;
                    }
                }
            } else {
                for m in mask.iter_mut() {
                    *m = false;
                }
            }
        }
        // A NULL cell is neither equal nor unequal to a value.
        "ne" => {
            let target_id = dict.get_id(filter_str);
            for (mi, &idx) in indices.iter().enumerate() {
                if mask[mi] {
                    let id = ids[idx as usize];
                    mask[mi] = id != NULL_SYMBOL_ID && Some(id) != target_id;
                }
            }
        }
        "contains" => {
            let matching_ids: std::collections::HashSet<u32> = (0..dict.len() as u32)
                .filter(|&id| dict.get(id).is_some_and(|s| s.contains(filter_str)))
                .collect();
            for (mi, &idx) in indices.iter().enumerate() {
                if mask[mi] {
                    mask[mi] = matching_ids.contains(&ids[idx as usize]);
                }
            }
        }
        _ => return None,
    }

    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Float `=` and `<>` compare exactly, as every other comparison path
    /// does. A NaN cell is NULL, so it is neither equal nor unequal.
    #[test]
    fn float_equality_is_exact() {
        assert_eq!(eval_numeric_f64(1e-20, "eq", 0.0), Some(false));
        assert_eq!(eval_numeric_f64(1e-20, "ne", 0.0), Some(true));
        assert_eq!(eval_numeric_f64(0.5, "eq", 0.5), Some(true));
        assert_eq!(eval_numeric_f64(0.5, "ne", 0.5), Some(false));
        assert_eq!(eval_numeric_f64(f64::NAN, "eq", 1.0), Some(false));
        assert_eq!(eval_numeric_f64(f64::NAN, "ne", 1.0), Some(false));
    }
}
