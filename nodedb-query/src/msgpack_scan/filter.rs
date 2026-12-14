// SPDX-License-Identifier: Apache-2.0

//! Binary filter evaluation on raw MessagePack documents.
//!
//! `ScanFilter::matches_binary(doc: &[u8])` evaluates a filter predicate
//! directly on msgpack bytes without decoding to `serde_json::Value`.
//! Every comparison derives from [`crate::truth::Truth`] and collapses once at
//! [`crate::truth::Edge::Filter`].

use std::cmp::Ordering;

use nodedb_crs::CrsContext;

use crate::expr::EvalError;
use crate::msgpack_scan::field::extract_field;
use crate::msgpack_scan::index::FieldIndex;
use crate::msgpack_scan::reader::{
    array_header, map_header, read_null, read_str, read_value, skip_value,
};
use crate::scan_filter::eval::{
    column_compare_truth, in_truth_with, not_in_truth_with, order_truth,
};
use crate::scan_filter::like::sql_like_match;
use crate::scan_filter::{FilterOp, ScanFilter};
use crate::truth::{Edge, Truth};

impl ScanFilter {
    /// Evaluate an AND-group of filters in Kleene three-valued logic,
    /// short-circuiting only on [`Truth::False`] or evaluation error.
    pub fn all_truth_binary(
        group: &[ScanFilter],
        doc: &[u8],
        crs: &CrsContext<'_>,
    ) -> Result<Truth, EvalError> {
        let mut acc = Truth::True;
        for f in group {
            acc = acc.and(f.eval_binary_truth(doc, crs)?);
            if acc == Truth::False {
                return Ok(Truth::False);
            }
        }
        Ok(acc)
    }

    /// Indexed counterpart of [`ScanFilter::all_truth_binary`].
    pub fn all_truth_binary_indexed(
        group: &[ScanFilter],
        doc: &[u8],
        idx: &FieldIndex,
        crs: &CrsContext<'_>,
    ) -> Result<Truth, EvalError> {
        let mut acc = Truth::True;
        for f in group {
            acc = acc.and(f.eval_binary_truth_indexed(doc, idx, crs)?);
            if acc == Truth::False {
                return Ok(Truth::False);
            }
        }
        Ok(acc)
    }

    /// Evaluate an AND-group of filters against raw MessagePack bytes.
    pub fn all_match_binary(
        group: &[ScanFilter],
        doc: &[u8],
        crs: &CrsContext<'_>,
    ) -> Result<bool, EvalError> {
        Ok(Edge::Filter.admits(Self::all_truth_binary(group, doc, crs)?))
    }

    /// Indexed counterpart of [`ScanFilter::all_match_binary`].
    pub fn all_match_binary_indexed(
        group: &[ScanFilter],
        doc: &[u8],
        idx: &FieldIndex,
        crs: &CrsContext<'_>,
    ) -> Result<bool, EvalError> {
        Ok(Edge::Filter.admits(Self::all_truth_binary_indexed(group, doc, idx, crs)?))
    }

    /// Evaluate `rls` fail-closed before user `WHERE` evaluation on MessagePack
    /// bytes. `False`, `Unknown`, and evaluation errors collapse to `false`.
    pub fn rls_admits_binary(rls: &[ScanFilter], doc: &[u8], crs: &CrsContext<'_>) -> bool {
        if rls.is_empty() {
            return true;
        }
        Self::all_truth_binary(rls, doc, crs)
            .map(|truth| Edge::Policy.admits(truth))
            .unwrap_or(false)
    }

    /// Indexed counterpart of [`ScanFilter::rls_admits_binary`].
    pub fn rls_admits_binary_indexed(
        rls: &[ScanFilter],
        doc: &[u8],
        idx: &FieldIndex,
        crs: &CrsContext<'_>,
    ) -> bool {
        if rls.is_empty() {
            return true;
        }
        Self::all_truth_binary_indexed(rls, doc, idx, crs)
            .map(|truth| Edge::Policy.admits(truth))
            .unwrap_or(false)
    }

    /// Evaluate `rls` fail-closed first; evaluate `where_filters` with `?`
    /// only when `rls` admits the row.
    pub fn rls_then_where_binary(
        rls: &[ScanFilter],
        where_filters: &[ScanFilter],
        doc: &[u8],
        crs: &CrsContext<'_>,
    ) -> Result<bool, EvalError> {
        if !Self::rls_admits_binary(rls, doc, crs) {
            return Ok(false);
        }
        Self::all_match_binary(where_filters, doc, crs)
    }

    /// Indexed counterpart of [`ScanFilter::rls_then_where_binary`].
    pub fn rls_then_where_binary_indexed(
        rls: &[ScanFilter],
        where_filters: &[ScanFilter],
        doc: &[u8],
        idx: &FieldIndex,
        crs: &CrsContext<'_>,
    ) -> Result<bool, EvalError> {
        if !Self::rls_admits_binary_indexed(rls, doc, idx, crs) {
            return Ok(false);
        }
        Self::all_match_binary_indexed(where_filters, doc, idx, crs)
    }

    /// Evaluate this filter against raw MessagePack bytes in three-valued logic.
    pub fn eval_binary_truth(&self, doc: &[u8], crs: &CrsContext<'_>) -> Result<Truth, EvalError> {
        let view =
            nodedb_types::ObjectView::new(doc).map_err(super::aggregate_helpers::decode_error)?;
        if view.format() == nodedb_types::ObjectFormat::Native {
            let value = view
                .decode()
                .map_err(super::aggregate_helpers::decode_error)?;
            return self.eval_truth(&value, crs);
        }
        if let Some(truth) = eval_composite_binary(self, doc, None, crs)? {
            return Ok(truth);
        }

        let Some((start, end)) = extract_field(doc, 0, &self.field).or_else(|| {
            let suffix = format!(".{}", self.field);
            find_field_by_suffix(doc, &suffix)
        }) else {
            return Ok(eval_missing_field_truth(self));
        };

        Ok(eval_op_truth(self, doc, start, end))
    }

    /// Evaluate using a pre-built `FieldIndex` for O(1) field lookup.
    pub fn eval_binary_truth_indexed(
        &self,
        doc: &[u8],
        idx: &FieldIndex,
        crs: &CrsContext<'_>,
    ) -> Result<Truth, EvalError> {
        let view =
            nodedb_types::ObjectView::new(doc).map_err(super::aggregate_helpers::decode_error)?;
        if view.format() == nodedb_types::ObjectFormat::Native {
            let value = view
                .decode()
                .map_err(super::aggregate_helpers::decode_error)?;
            return self.eval_truth(&value, crs);
        }
        if let Some(truth) = eval_composite_binary(self, doc, Some(idx), crs)? {
            return Ok(truth);
        }

        let Some((start, end)) = idx
            .get(&self.field)
            .or_else(|| find_field_by_suffix(doc, &format!(".{}", self.field)))
        else {
            return Ok(eval_missing_field_truth(self));
        };

        Ok(eval_op_truth(self, doc, start, end))
    }

    /// Evaluate this filter against a raw MessagePack document.
    pub fn matches_binary(&self, doc: &[u8], crs: &CrsContext<'_>) -> Result<bool, EvalError> {
        Ok(Edge::Filter.admits(self.eval_binary_truth(doc, crs)?))
    }

    /// Evaluate using a pre-built `FieldIndex` for O(1) field lookup.
    pub fn matches_binary_indexed(
        &self,
        doc: &[u8],
        idx: &FieldIndex,
        crs: &CrsContext<'_>,
    ) -> Result<bool, EvalError> {
        Ok(Edge::Filter.admits(self.eval_binary_truth_indexed(doc, idx, crs)?))
    }
}

fn eval_composite_binary(
    filter: &ScanFilter,
    doc: &[u8],
    idx: Option<&FieldIndex>,
    crs: &CrsContext<'_>,
) -> Result<Option<Truth>, EvalError> {
    match filter.op {
        FilterOp::MatchAll | FilterOp::Exists | FilterOp::NotExists => Ok(Some(Truth::True)),
        FilterOp::Or => Ok(Some(or_clauses_binary_truth(
            &filter.clauses,
            doc,
            idx,
            crs,
        )?)),
        FilterOp::Not => {
            if filter.clauses.is_empty() {
                return Ok(Some(Truth::False));
            }
            Ok(Some(
                or_clauses_binary_truth(&filter.clauses, doc, idx, crs)?.not(),
            ))
        }
        FilterOp::Expr => Ok(Some(match filter.expr.as_ref() {
            Some(expr) => {
                let value = nodedb_types::decode_object(doc)
                    .map_err(super::aggregate_helpers::decode_error)?;
                Truth::from_truthy(&expr.eval(&value, crs)?)
            }
            None => Truth::False,
        })),
        _ => Ok(None),
    }
}

fn or_clauses_binary_truth(
    clauses: &[Vec<ScanFilter>],
    doc: &[u8],
    idx: Option<&FieldIndex>,
    crs: &CrsContext<'_>,
) -> Result<Truth, EvalError> {
    let mut acc = Truth::False;
    for clause in clauses {
        let group_truth = match idx {
            Some(i) => ScanFilter::all_truth_binary_indexed(clause, doc, i, crs)?,
            None => ScanFilter::all_truth_binary(clause, doc, crs)?,
        };
        acc = acc.or(group_truth);
        if acc == Truth::True {
            return Ok(Truth::True);
        }
    }
    Ok(acc)
}

fn eval_missing_field_truth(filter: &ScanFilter) -> Truth {
    match filter.op {
        FilterOp::IsNull => Truth::True,
        FilterOp::IsNotNull => Truth::False,
        FilterOp::In => in_truth_with(&filter.value, true, |_| Truth::Unknown),
        FilterOp::NotIn => not_in_truth_with(&filter.value, true, |_| Truth::Unknown),
        FilterOp::MatchAll | FilterOp::Exists | FilterOp::NotExists => Truth::True,
        _ => Truth::Unknown,
    }
}

/// Shared filter op evaluation returning [`Truth`].
fn eval_op_truth(filter: &ScanFilter, doc: &[u8], start: usize, end: usize) -> Truth {
    match filter.op {
        FilterOp::IsNull => Truth::from_bool(read_null(doc, start)),
        FilterOp::IsNotNull => Truth::from_bool(!read_null(doc, start)),
        FilterOp::Eq
        | FilterOp::Ne
        | FilterOp::Gt
        | FilterOp::Gte
        | FilterOp::Lt
        | FilterOp::Lte => order_truth(filter.op, cmp_value(doc, start, end, &filter.value)),
        FilterOp::Contains => {
            if read_null(doc, start) || filter.value.is_null() {
                Truth::Unknown
            } else if let (Some(s), Some(pattern)) = (read_str(doc, start), filter.value.as_str()) {
                Truth::from_bool(s.contains(pattern))
            } else {
                Truth::False
            }
        }
        FilterOp::Like => str_match_truth(doc, start, &filter.value, false, false),
        FilterOp::NotLike => str_match_truth(doc, start, &filter.value, false, true),
        FilterOp::Ilike => str_match_truth(doc, start, &filter.value, true, false),
        FilterOp::NotIlike => str_match_truth(doc, start, &filter.value, true, true),
        FilterOp::In => in_truth_with(&filter.value, read_null(doc, start), |v| {
            order_truth(FilterOp::Eq, cmp_value(doc, start, end, v))
        }),
        FilterOp::NotIn => not_in_truth_with(&filter.value, read_null(doc, start), |v| {
            order_truth(FilterOp::Eq, cmp_value(doc, start, end, v))
        }),
        FilterOp::ArrayContains => array_contains_binary_truth(doc, start, &filter.value),
        FilterOp::ArrayContainsAll => {
            if read_null(doc, start) {
                Truth::Unknown
            } else if array_header(doc, start).is_none() {
                Truth::False
            } else if let Some(needles) = filter.value.as_array_iter() {
                let mut acc = Truth::True;
                for needle in needles {
                    acc = acc.and(array_contains_binary_truth(doc, start, needle));
                    if acc == Truth::False {
                        return Truth::False;
                    }
                }
                acc
            } else {
                Truth::False
            }
        }
        FilterOp::ArrayOverlap => {
            if read_null(doc, start) {
                Truth::Unknown
            } else if array_header(doc, start).is_none() {
                Truth::False
            } else if let Some(needles) = filter.value.as_array_iter() {
                let mut acc = Truth::False;
                for needle in needles {
                    acc = acc.or(array_contains_binary_truth(doc, start, needle));
                    if acc == Truth::True {
                        return Truth::True;
                    }
                }
                acc
            } else {
                Truth::False
            }
        }
        FilterOp::GtColumn
        | FilterOp::GteColumn
        | FilterOp::LtColumn
        | FilterOp::LteColumn
        | FilterOp::EqColumn
        | FilterOp::NeColumn => {
            let other_col = match &filter.value {
                nodedb_types::Value::String(s) => s.as_str(),
                _ => return Truth::False,
            };
            let other_range = extract_field(doc, 0, other_col).or_else(|| {
                let suffix = format!(".{other_col}");
                find_field_by_suffix(doc, &suffix)
            });
            let Some((other_start, other_end)) = other_range else {
                return Truth::Unknown;
            };
            let Some(left) = read_field_value(doc, start, end) else {
                return Truth::Unknown;
            };
            let Some(right) = read_field_value(doc, other_start, other_end) else {
                return Truth::Unknown;
            };
            column_compare_truth(filter.op, &left, &right)
        }
        FilterOp::MatchAll | FilterOp::Exists | FilterOp::NotExists => Truth::True,
        FilterOp::Or | FilterOp::Not | FilterOp::Expr => Truth::False,
    }
}

/// Find a field in a msgpack map by suffix match (e.g., ".amount" matches "orders.amount").
fn find_field_by_suffix(doc: &[u8], suffix: &str) -> Option<(usize, usize)> {
    let (count, mut pos) = map_header(doc, 0)?;
    for _ in 0..count {
        let key = read_str(doc, pos);
        let key_end = skip_value(doc, pos)?;
        let val_start = key_end;
        let val_end = skip_value(doc, val_start)?;
        if let Some(k) = key
            && k.ends_with(suffix)
        {
            return Some((val_start, val_end));
        }
        pos = val_end;
    }
    None
}

#[inline]
fn read_field_value(buf: &[u8], start: usize, end: usize) -> Option<nodedb_types::Value> {
    if let Some(v) = read_value(buf, start) {
        return Some(v);
    }
    nodedb_types::json_msgpack::value_from_msgpack(buf.get(start..end)?).ok()
}

#[inline]
fn cmp_value(
    buf: &[u8],
    start: usize,
    end: usize,
    filter_val: &nodedb_types::Value,
) -> Option<Ordering> {
    if filter_val.is_null() {
        return None;
    }
    read_field_value(buf, start, end)?.sql_order(filter_val)
}

#[inline]
fn str_match_truth(
    buf: &[u8],
    offset: usize,
    pattern_val: &nodedb_types::Value,
    icase: bool,
    negate: bool,
) -> Truth {
    if read_null(buf, offset) || pattern_val.is_null() {
        return Truth::Unknown;
    }
    match (read_str(buf, offset), pattern_val.as_str()) {
        (Some(s), Some(pattern)) => Truth::from_bool(sql_like_match(s, pattern, icase) != negate),
        _ => Truth::False,
    }
}

fn array_contains_binary_truth(buf: &[u8], start: usize, needle: &nodedb_types::Value) -> Truth {
    if read_null(buf, start) || needle.is_null() {
        return Truth::Unknown;
    }
    let Some((count, mut pos)) = array_header(buf, start) else {
        return Truth::False;
    };
    let mut saw_unknown = false;
    for _ in 0..count {
        let Some(elem_end) = skip_value(buf, pos) else {
            return Truth::False;
        };
        match order_truth(FilterOp::Eq, cmp_value(buf, pos, elem_end, needle)) {
            Truth::True => return Truth::True,
            Truth::False => {}
            Truth::Unknown => saw_unknown = true,
        }
        pos = elem_end;
    }
    if saw_unknown {
        Truth::Unknown
    } else {
        Truth::False
    }
}

#[cfg(test)]
#[path = "filter_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "filter_native_tests.rs"]
mod native_tests;
