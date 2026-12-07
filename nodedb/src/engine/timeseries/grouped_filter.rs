// SPDX-License-Identifier: BUSL-1.1

//! SIMD three-valued bitmask filter evaluation for columnar data.
//!
//! Evaluates `ScanFilter` predicates directly on typed column vectors as
//! `(true_mask, unknown_mask)` pairs in Kleene three-valued logic, collapsing
//! once at the filter boundary (`true_mask`).

use nodedb_query::Truth;
use nodedb_query::scan_filter::FilterOp;
use nodedb_query::simd_filter::{self, FilterSimdRuntime};
use nodedb_types::Value;

use super::columnar_memtable::{ColumnData, ColumnType, NULL_SYMBOL_ID};
use super::row_cells::{bool_value, decimal_value, uuid_value};
use crate::bridge::scan_filter::ScanFilter;

/// A predicate the grouped scan cannot lower onto typed column vectors.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("predicate `{field} {op}` cannot be evaluated by the timeseries grouped scan: {reason}")]
pub struct UnsupportedPredicate {
    pub field: String,
    pub op: &'static str,
    pub reason: &'static str,
}

impl UnsupportedPredicate {
    pub(super) fn new(f: &ScanFilter, reason: &'static str) -> Self {
        Self {
            field: f.field.clone(),
            op: f.op.as_str(),
            reason,
        }
    }
}

/// Vectorized three-valued truth bitmask (`T` and `U` disjoint; `F = !(T | U)`).
pub(super) struct TruthMask {
    pub(super) true_mask: Vec<u64>,
    pub(super) unknown_mask: Vec<u64>,
}

impl TruthMask {
    fn all_true(row_count: usize) -> Self {
        Self {
            true_mask: simd_filter::bitmask_all(row_count),
            unknown_mask: vec![0u64; simd_filter::words_for(row_count)],
        }
    }

    fn all_false(row_count: usize) -> Self {
        let zeros = vec![0u64; simd_filter::words_for(row_count)];
        Self {
            true_mask: zeros.clone(),
            unknown_mask: zeros,
        }
    }

    fn all_unknown(row_count: usize) -> Self {
        Self {
            true_mask: vec![0u64; simd_filter::words_for(row_count)],
            unknown_mask: simd_filter::bitmask_all(row_count),
        }
    }

    fn and(self, rhs: Self, row_count: usize) -> Self {
        let true_mask = simd_filter::bitmask_and(&self.true_mask, &rhs.true_mask);
        let lhs_not_false = simd_filter::bitmask_or(&self.true_mask, &self.unknown_mask);
        let rhs_not_false = simd_filter::bitmask_or(&rhs.true_mask, &rhs.unknown_mask);
        let not_false = simd_filter::bitmask_and(&lhs_not_false, &rhs_not_false);
        let not_true = simd_filter::bitmask_not(&true_mask, row_count);
        let unknown_mask = simd_filter::bitmask_and(&not_false, &not_true);
        Self {
            true_mask,
            unknown_mask,
        }
    }

    fn or(self, rhs: Self, row_count: usize) -> Self {
        let true_mask = simd_filter::bitmask_or(&self.true_mask, &rhs.true_mask);
        let either_unknown = simd_filter::bitmask_or(&self.unknown_mask, &rhs.unknown_mask);
        let not_true = simd_filter::bitmask_not(&true_mask, row_count);
        let unknown_mask = simd_filter::bitmask_and(&either_unknown, &not_true);
        Self {
            true_mask,
            unknown_mask,
        }
    }

    fn not(self, row_count: usize) -> Self {
        let known_true_or_unknown = simd_filter::bitmask_or(&self.true_mask, &self.unknown_mask);
        Self {
            true_mask: simd_filter::bitmask_not(&known_true_or_unknown, row_count),
            unknown_mask: self.unknown_mask,
        }
    }
}

/// Evaluate `ScanFilter` predicates on columnar data, returning a bitmask.
///
/// Bit *i* is set iff row *i* satisfies ALL filters in SQL three-valued logic
/// (`Edge::Filter` collapse: `Truth::True` only).
pub fn eval_filters_to_bitmask<'a>(
    filters: &[ScanFilter],
    schema: &[(String, ColumnType)],
    columns: &[Option<&'a ColumnData>],
    sym_lookup: &dyn Fn(usize) -> Option<&'a nodedb_types::timeseries::SymbolDictionary>,
    row_count: usize,
) -> Result<Vec<u64>, UnsupportedPredicate> {
    let rt = simd_filter::filter_runtime();
    let truth_mask =
        eval_group_truth_mask(rt, filters, schema, columns, sym_lookup, row_count, false)?;
    Ok(truth_mask.true_mask)
}

/// Evaluate RLS predicates fail-closed FIRST, then user `WHERE` filters with `?`.
///
/// Missing columns in `rls_filters` evaluate as SQL NULL in three-valued logic
/// (hiding rows without error), while unlowerable `rls_filters` predicates fail
/// with `UnsupportedPredicate` before `where_filters` runs. If `rls_filters`
/// hides every row in the batch, `where_filters` is skipped.
pub fn eval_rls_then_where_bitmask<'a>(
    rls_filters: &[ScanFilter],
    where_filters: &[ScanFilter],
    schema: &[(String, ColumnType)],
    columns: &[Option<&'a ColumnData>],
    sym_lookup: &dyn Fn(usize) -> Option<&'a nodedb_types::timeseries::SymbolDictionary>,
    row_count: usize,
) -> Result<Vec<u64>, UnsupportedPredicate> {
    let rt = simd_filter::filter_runtime();
    let mut mask = if rls_filters.is_empty() {
        simd_filter::bitmask_all(row_count)
    } else {
        eval_group_truth_mask(
            rt,
            rls_filters,
            schema,
            columns,
            sym_lookup,
            row_count,
            true,
        )?
        .true_mask
    };
    if !where_filters.is_empty() && simd_filter::popcount(&mask) > 0 {
        let where_mask = eval_group_truth_mask(
            rt,
            where_filters,
            schema,
            columns,
            sym_lookup,
            row_count,
            false,
        )?
        .true_mask;
        mask = simd_filter::bitmask_and(&mask, &where_mask);
    }
    Ok(mask)
}

fn eval_group_truth_mask<'a>(
    rt: &FilterSimdRuntime,
    filters: &[ScanFilter],
    schema: &[(String, ColumnType)],
    columns: &[Option<&'a ColumnData>],
    sym_lookup: &dyn Fn(usize) -> Option<&'a nodedb_types::timeseries::SymbolDictionary>,
    row_count: usize,
    missing_col_unknown: bool,
) -> Result<TruthMask, UnsupportedPredicate> {
    let mut acc = TruthMask::all_true(row_count);
    for f in filters {
        let step = eval_single_truth_mask(
            rt,
            f,
            schema,
            columns,
            sym_lookup,
            row_count,
            missing_col_unknown,
        )?;
        acc = acc.and(step, row_count);
    }
    Ok(acc)
}

fn eval_clauses_truth_mask<'a>(
    rt: &FilterSimdRuntime,
    clauses: &[Vec<ScanFilter>],
    schema: &[(String, ColumnType)],
    columns: &[Option<&'a ColumnData>],
    sym_lookup: &dyn Fn(usize) -> Option<&'a nodedb_types::timeseries::SymbolDictionary>,
    row_count: usize,
    missing_col_unknown: bool,
) -> Result<TruthMask, UnsupportedPredicate> {
    let mut acc = TruthMask::all_false(row_count);
    for group in clauses {
        let step = eval_group_truth_mask(
            rt,
            group,
            schema,
            columns,
            sym_lookup,
            row_count,
            missing_col_unknown,
        )?;
        acc = acc.or(step, row_count);
    }
    Ok(acc)
}

fn eval_single_truth_mask<'a>(
    rt: &FilterSimdRuntime,
    f: &ScanFilter,
    schema: &[(String, ColumnType)],
    columns: &[Option<&'a ColumnData>],
    sym_lookup: &dyn Fn(usize) -> Option<&'a nodedb_types::timeseries::SymbolDictionary>,
    row_count: usize,
    missing_col_unknown: bool,
) -> Result<TruthMask, UnsupportedPredicate> {
    match f.op {
        FilterOp::MatchAll => return Ok(TruthMask::all_true(row_count)),
        FilterOp::Or => {
            return eval_clauses_truth_mask(
                rt,
                &f.clauses,
                schema,
                columns,
                sym_lookup,
                row_count,
                missing_col_unknown,
            );
        }
        FilterOp::Not => {
            if f.clauses.is_empty() {
                return Ok(TruthMask::all_false(row_count));
            }
            let inner = eval_clauses_truth_mask(
                rt,
                &f.clauses,
                schema,
                columns,
                sym_lookup,
                row_count,
                missing_col_unknown,
            )?;
            return Ok(inner.not(row_count));
        }
        _ => {}
    }

    if !f.clauses.is_empty() {
        return Err(UnsupportedPredicate::new(f, "nested clauses"));
    }
    if f.expr.is_some() {
        return super::grouped_filter_expr::eval_expr_truth_mask(
            f, schema, columns, sym_lookup, row_count,
        );
    }
    if !matches!(
        f.op,
        FilterOp::IsNull
            | FilterOp::IsNotNull
            | FilterOp::Eq
            | FilterOp::Ne
            | FilterOp::Gt
            | FilterOp::Gte
            | FilterOp::Lt
            | FilterOp::Lte
    ) {
        return Err(UnsupportedPredicate::new(
            f,
            "operator not supported by grouped scan",
        ));
    }

    let Some(col_pos) = schema.iter().position(|(n, _)| n == &f.field) else {
        if missing_col_unknown {
            return Ok(match f.op {
                FilterOp::IsNull => TruthMask::all_true(row_count),
                FilterOp::IsNotNull => TruthMask::all_false(row_count),
                _ => TruthMask::all_unknown(row_count),
            });
        }
        return Err(UnsupportedPredicate::new(f, "column not in the schema"));
    };
    let (_, col_type) = &schema[col_pos];
    let col_data =
        columns[col_pos].ok_or(UnsupportedPredicate::new(f, "column data not loaded"))?;

    let known = known_mask(rt, col_data, row_count);
    if matches!(f.op, FilterOp::IsNull | FilterOp::IsNotNull) {
        let true_mask = if f.op == FilterOp::IsNull {
            simd_filter::bitmask_not(&known, row_count)
        } else {
            known
        };
        return Ok(TruthMask {
            true_mask,
            unknown_mask: vec![0u64; simd_filter::words_for(row_count)],
        });
    }

    if matches!(
        f.op,
        FilterOp::Eq | FilterOp::Ne | FilterOp::Gt | FilterOp::Gte | FilterOp::Lt | FilterOp::Lte
    ) && f.value.is_null()
    {
        return Ok(TruthMask::all_unknown(row_count));
    }

    if matches!(
        col_type,
        ColumnType::Decimal(_) | ColumnType::Uuid | ColumnType::Bool
    ) {
        return typed_column_mask(f, col_data, row_count);
    }

    let unknown_mask = simd_filter::bitmask_not(&known, row_count);
    let raw_true = match col_type {
        ColumnType::Float64 => {
            let fv = f
                .value
                .as_f64()
                .ok_or(UnsupportedPredicate::new(f, "literal is not a float"))?;
            let vals = col_data.as_f64();
            let slice = &vals[..row_count.min(vals.len())];
            match f.op {
                FilterOp::Gt => (rt.gt_f64)(slice, fv),
                FilterOp::Gte => (rt.gte_f64)(slice, fv),
                FilterOp::Lt => (rt.lt_f64)(slice, fv),
                FilterOp::Lte => (rt.lte_f64)(slice, fv),
                FilterOp::Eq => {
                    let a = (rt.gte_f64)(slice, fv - f64::EPSILON);
                    let b = (rt.lte_f64)(slice, fv + f64::EPSILON);
                    simd_filter::bitmask_and(&a, &b)
                }
                FilterOp::Ne => {
                    let a = (rt.gte_f64)(slice, fv - f64::EPSILON);
                    let b = (rt.lte_f64)(slice, fv + f64::EPSILON);
                    let ne = simd_filter::bitmask_not(&simd_filter::bitmask_and(&a, &b), row_count);
                    simd_filter::bitmask_and(&ne, &known)
                }
                _ => return Err(UnsupportedPredicate::new(f, "operator on a float column")),
            }
        }
        ColumnType::Int64 => {
            let fv = f
                .value
                .as_i64()
                .ok_or(UnsupportedPredicate::new(f, "literal is not an integer"))?;
            i64_column_mask(rt, f, col_data.as_i64(), fv, row_count)?
        }
        ColumnType::Timestamp(kind) => {
            let fv = kind
                .literal_ms(&f.value)
                .ok_or(UnsupportedPredicate::new(f, "literal is not an instant"))?;
            i64_column_mask(rt, f, col_data.as_timestamps(), fv, row_count)?
        }
        ColumnType::Symbol | ColumnType::Text => {
            let filter_str = f
                .value
                .as_str()
                .ok_or(UnsupportedPredicate::new(f, "literal is not a string"))?;
            let dict = sym_lookup(col_pos)
                .ok_or(UnsupportedPredicate::new(f, "symbol dictionary not loaded"))?;
            let sym_ids = col_data.as_symbols();
            let slice = &sym_ids[..row_count.min(sym_ids.len())];
            match f.op {
                FilterOp::Eq => {
                    if let Some(target_id) = dict.get_id(filter_str) {
                        (rt.eq_u32)(slice, target_id)
                    } else {
                        vec![0u64; simd_filter::words_for(row_count)]
                    }
                }
                FilterOp::Ne => match dict.get_id(filter_str) {
                    Some(target_id) => {
                        simd_filter::bitmask_and(&(rt.ne_u32)(slice, target_id), &known)
                    }
                    None => known.clone(),
                },
                _ => return Err(UnsupportedPredicate::new(f, "operator on a symbol column")),
            }
        }
        ColumnType::Decimal(_) | ColumnType::Uuid | ColumnType::Bool => unreachable!(),
    };

    let true_mask = simd_filter::bitmask_and(&raw_true, &known);
    Ok(TruthMask {
        true_mask,
        unknown_mask,
    })
}

/// Apply sparse index block-level skip to a bitmask.
pub fn apply_sparse_skip(
    mask: &mut [u64],
    sparse_idx: &super::sparse_index::SparseIndex,
    time_range: (i64, i64),
    row_count: usize,
) {
    let surviving = sparse_idx.filter_blocks(time_range.0, time_range.1, &[]);
    let total_blocks = sparse_idx.block_count();
    let mut block_alive = vec![false; total_blocks];
    for &bi in &surviving {
        if bi < total_blocks {
            block_alive[bi] = true;
        }
    }
    for (bi, &alive) in block_alive.iter().enumerate() {
        if alive {
            continue;
        }
        let (start, end) = sparse_idx.block_row_range(bi);
        let end = end.min(row_count);
        for row in start..end {
            let word_idx = row / 64;
            let bit_idx = row % 64;
            if word_idx < mask.len() {
                mask[word_idx] &= !(1u64 << bit_idx);
            }
        }
    }
}

/// Bitmask of rows whose cell in `col_data` is non-NULL (`known`), shared
/// across columnar and timeseries vectorized filter paths.
pub(crate) fn known_mask(
    rt: &FilterSimdRuntime,
    col_data: &ColumnData,
    row_count: usize,
) -> Vec<u64> {
    match col_data {
        ColumnData::Symbol(ids) => (rt.ne_u32)(&ids[..row_count.min(ids.len())], NULL_SYMBOL_ID),
        ColumnData::Float64(vals) => {
            (rt.gte_f64)(&vals[..row_count.min(vals.len())], f64::NEG_INFINITY)
        }
        ColumnData::DictEncoded { valid, .. } => dict_valid_mask(valid, row_count),
        ColumnData::Int64(_) | ColumnData::Timestamp(_) => simd_filter::bitmask_all(row_count),
        ColumnData::Decimal(_) | ColumnData::Uuid(_) | ColumnData::Bool(_) => {
            let mut known = vec![0u64; simd_filter::words_for(row_count)];
            for row in 0..row_count.min(col_data.len()) {
                if !matches!(typed_cell(col_data, row), Value::Null) {
                    known[row / 64] |= 1u64 << (row % 64);
                }
            }
            known
        }
    }
}

/// Pack a `&[bool]` dictionary validity slice into a `u64` bitmask.
pub(crate) fn dict_valid_mask(valid: &[bool], row_count: usize) -> Vec<u64> {
    let mut known = vec![0u64; simd_filter::words_for(row_count)];
    for (row, &ok) in valid.iter().take(row_count).enumerate() {
        if ok {
            known[row / 64] |= 1u64 << (row % 64);
        }
    }
    known
}

fn typed_cell(col_data: &ColumnData, row: usize) -> Value {
    match col_data {
        ColumnData::Decimal(v) => decimal_value(v.get(row).copied().flatten()),
        ColumnData::Uuid(v) => uuid_value(v.get(row).copied().flatten()),
        ColumnData::Bool(v) => bool_value(v.get(row).copied().flatten()),
        _ => Value::Null,
    }
}

fn typed_column_mask(
    f: &ScanFilter,
    col_data: &ColumnData,
    row_count: usize,
) -> Result<TruthMask, UnsupportedPredicate> {
    let crs = nodedb_crs::CrsContext::builtin_only();
    let words = simd_filter::words_for(row_count);
    let mut true_mask = vec![0u64; words];
    let mut unknown_mask = vec![0u64; words];
    for row in 0..row_count.min(col_data.len()) {
        let doc = Value::Object(std::collections::HashMap::from([(
            f.field.clone(),
            typed_cell(col_data, row),
        )]));
        match f
            .eval_truth(&doc, &crs)
            .map_err(|_| UnsupportedPredicate::new(f, "comparison on a typed column"))?
        {
            Truth::True => true_mask[row / 64] |= 1u64 << (row % 64),
            Truth::Unknown => unknown_mask[row / 64] |= 1u64 << (row % 64),
            Truth::False => {}
        }
    }
    Ok(TruthMask {
        true_mask,
        unknown_mask,
    })
}

fn i64_column_mask(
    rt: &FilterSimdRuntime,
    f: &ScanFilter,
    vals: &[i64],
    fv: i64,
    row_count: usize,
) -> Result<Vec<u64>, UnsupportedPredicate> {
    let slice = &vals[..row_count.min(vals.len())];
    Ok(match f.op {
        FilterOp::Gt => (rt.gt_i64)(slice, fv),
        FilterOp::Gte => (rt.gte_i64)(slice, fv),
        FilterOp::Lt => (rt.lt_i64)(slice, fv),
        FilterOp::Lte => (rt.lte_i64)(slice, fv),
        FilterOp::Eq => {
            let a = (rt.gte_i64)(slice, fv);
            let b = (rt.lte_i64)(slice, fv);
            simd_filter::bitmask_and(&a, &b)
        }
        FilterOp::Ne => {
            let a = (rt.gte_i64)(slice, fv);
            let b = (rt.lte_i64)(slice, fv);
            simd_filter::bitmask_not(&simd_filter::bitmask_and(&a, &b), slice.len())
        }
        _ => {
            return Err(UnsupportedPredicate::new(
                f,
                "operator on an integer or time column",
            ));
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kleene_not_excludes_null_float_rows() {
        let schema = vec![("v".to_string(), ColumnType::Float64)];
        let col = ColumnData::Float64(vec![10.0, f64::NAN, 5.0]);
        let cols = vec![Some(&col)];
        let sym = |_: usize| None;
        let not_eq_5 = ScanFilter {
            field: String::new(),
            op: FilterOp::Not,
            value: Value::Null,
            clauses: vec![vec![ScanFilter {
                field: "v".into(),
                op: FilterOp::Eq,
                value: Value::Float(5.0),
                clauses: Vec::new(),
                expr: None,
            }]],
            expr: None,
        };
        let mask = eval_filters_to_bitmask(&[not_eq_5], &schema, &cols, &sym, 3).unwrap();
        assert_eq!(mask[0] & 0b111, 0b001);
    }

    #[test]
    fn rls_fail_closed_hides_rows_and_skips_where_errors() {
        let schema = vec![("v".to_string(), ColumnType::Float64)];
        let col = ColumnData::Float64(vec![1.0, 2.0]);
        let cols = vec![Some(&col)];
        let sym = |_: usize| None;

        let hide_all_rls = ScanFilter {
            field: "v".into(),
            op: FilterOp::Gt,
            value: Value::Float(100.0),
            clauses: Vec::new(),
            expr: None,
        };
        let invalid_where = ScanFilter {
            field: "missing_col".into(),
            op: FilterOp::Eq,
            value: Value::Float(1.0),
            clauses: Vec::new(),
            expr: None,
        };

        let mask = eval_rls_then_where_bitmask(
            &[hide_all_rls],
            std::slice::from_ref(&invalid_where),
            &schema,
            &cols,
            &sym,
            2,
        )
        .expect("hidden rows must not evaluate WHERE");
        assert_eq!(mask[0] & 0b11, 0);

        let err_rls = ScanFilter {
            field: "missing_rls_col".into(),
            op: FilterOp::Eq,
            value: Value::Float(1.0),
            clauses: Vec::new(),
            expr: None,
        };
        let mask_err = eval_rls_then_where_bitmask(
            &[err_rls],
            std::slice::from_ref(&invalid_where),
            &schema,
            &cols,
            &sym,
            2,
        )
        .expect("failing RLS predicate must fail closed");
        assert_eq!(mask_err[0] & 0b11, 0);

        let admit_one_rls = ScanFilter {
            field: "v".into(),
            op: FilterOp::Eq,
            value: Value::Float(1.0),
            clauses: Vec::new(),
            expr: None,
        };
        let err = eval_rls_then_where_bitmask(
            &[admit_one_rls],
            &[invalid_where],
            &schema,
            &cols,
            &sym,
            2,
        );
        assert!(err.is_err(), "visible batch must surface WHERE errors");
    }

    #[test]
    fn unlowerable_rls_predicate_errors_and_skips_where() {
        let schema = vec![("v".to_string(), ColumnType::Float64)];
        let col = ColumnData::Float64(vec![1.0, 2.0]);
        let cols = vec![Some(&col)];
        let sym = |_: usize| None;

        let like_rls = ScanFilter {
            field: "v".into(),
            op: FilterOp::Like,
            value: Value::String("1%".into()),
            clauses: Vec::new(),
            expr: None,
        };
        let invalid_where = ScanFilter {
            field: "missing_col".into(),
            op: FilterOp::Eq,
            value: Value::Float(1.0),
            clauses: Vec::new(),
            expr: None,
        };

        let err =
            eval_rls_then_where_bitmask(&[like_rls], &[invalid_where], &schema, &cols, &sym, 2)
                .expect_err("unlowerable RLS predicate must fail closed with error");
        assert_ne!(err.field, "missing_col");
    }
}
