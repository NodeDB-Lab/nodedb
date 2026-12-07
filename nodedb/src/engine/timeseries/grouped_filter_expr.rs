// SPDX-License-Identifier: BUSL-1.1

//! Per-row `SqlExpr` predicate evaluation for timeseries grouped scans.
//!
//! Preserves Kleene three-valued logic (`true_mask`, `unknown_mask`) and fails
//! closed on evaluation errors so RLS policies carried in `filter_predicates`
//! never admit rows on error.

use std::collections::HashMap;

use nodedb_crs::CrsContext;
use nodedb_query::Truth;
use nodedb_query::simd_filter;
use nodedb_types::Value;
use nodedb_types::timeseries::SymbolDictionary;

use super::columnar_memtable::{ColumnData, ColumnType};
use super::grouped_filter::{TruthMask, UnsupportedPredicate};
use super::row_cells::{bool_value, decimal_value, uuid_value};
use crate::bridge::scan_filter::ScanFilter;

/// Evaluate an expression `ScanFilter` (`f.expr.is_some()`) row by row into a
/// Kleene three-valued [`TruthMask`].
pub(super) fn eval_expr_truth_mask<'a>(
    f: &ScanFilter,
    schema: &[(String, ColumnType)],
    columns: &[Option<&'a ColumnData>],
    sym_lookup: &dyn Fn(usize) -> Option<&'a SymbolDictionary>,
    row_count: usize,
) -> Result<TruthMask, UnsupportedPredicate> {
    let Some(expr) = f.expr.as_ref() else {
        return Err(UnsupportedPredicate::new(f, "missing expression payload"));
    };

    let ref_names = nodedb_query::expr_parse::referenced_columns(expr);
    let mut col_indices: Vec<(String, usize, ColumnType)> = Vec::with_capacity(ref_names.len());
    for name in ref_names {
        let Some(pos) = schema.iter().position(|(n, _)| n == &name) else {
            return Err(UnsupportedPredicate::new(f, "column not in the schema"));
        };
        let Some(col) = columns.get(pos).and_then(|c| *c) else {
            return Err(UnsupportedPredicate::new(f, "column data not loaded"));
        };
        if col.len() < row_count {
            return Err(UnsupportedPredicate::new(
                f,
                "column length shorter than rows",
            ));
        }
        col_indices.push((name, pos, schema[pos].1));
    }

    let words = simd_filter::words_for(row_count);
    let mut true_mask = vec![0u64; words];
    let mut unknown_mask = vec![0u64; words];
    let crs = CrsContext::builtin_only();
    let mut row_map = HashMap::with_capacity(col_indices.len());

    for row_idx in 0..row_count {
        row_map.clear();
        for (name, pos, ty) in &col_indices {
            let Some(col) = columns.get(*pos).and_then(|c| *c) else {
                return Err(UnsupportedPredicate::new(f, "column data not loaded"));
            };
            let val = decode_cell(col, *ty, *pos, row_idx, sym_lookup)
                .map_err(|_| UnsupportedPredicate::new(f, "invalid cell value"))?;
            row_map.insert(name.clone(), val);
        }
        let row_obj = Value::Object(std::mem::take(&mut row_map));
        let val = expr
            .eval(&row_obj, &crs)
            .map_err(|_| UnsupportedPredicate::new(f, "expression evaluation failed"))?;
        if let Value::Object(reclaimed) = row_obj {
            row_map = reclaimed;
        }
        match Truth::from_truthy(&val) {
            Truth::True => true_mask[row_idx / 64] |= 1u64 << (row_idx % 64),
            Truth::Unknown => unknown_mask[row_idx / 64] |= 1u64 << (row_idx % 64),
            Truth::False => {}
        }
    }

    Ok(TruthMask {
        true_mask,
        unknown_mask,
    })
}

fn decode_cell<'a>(
    col: &'a ColumnData,
    ty: ColumnType,
    col_idx: usize,
    row_idx: usize,
    sym_lookup: &dyn Fn(usize) -> Option<&'a SymbolDictionary>,
) -> Result<Value, nodedb_types::datetime::NdbDateTimeError> {
    let val = match ty {
        ColumnType::Timestamp(kind) => return kind.cell_value(col.as_timestamps()[row_idx]),
        ColumnType::Int64 => Value::Integer(col.as_i64()[row_idx]),
        ColumnType::Float64 => {
            let v = col.as_f64()[row_idx];
            if v.is_nan() {
                Value::Null
            } else {
                Value::Float(v)
            }
        }
        ColumnType::Symbol | ColumnType::Text => match col {
            ColumnData::Symbol(ids) => sym_lookup(col_idx)
                .and_then(|dict| dict.get(ids[row_idx]))
                .map(|s| Value::String(s.to_string()))
                .unwrap_or(Value::Null),
            ColumnData::DictEncoded {
                ids,
                dictionary,
                valid,
                ..
            } => {
                if valid.get(row_idx).copied().unwrap_or(false) {
                    dictionary
                        .get(ids[row_idx] as usize)
                        .map(|s| Value::String(s.clone()))
                        .unwrap_or(Value::Null)
                } else {
                    Value::Null
                }
            }
            _ => Value::Null,
        },
        ColumnType::Decimal(_) => decimal_value(col.as_decimals()[row_idx]),
        ColumnType::Uuid => uuid_value(col.as_uuids()[row_idx]),
        ColumnType::Bool => bool_value(col.as_bools()[row_idx]),
    };
    Ok(val)
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_query::expr::{BinaryOp, SqlExpr};
    use nodedb_query::scan_filter::FilterOp;

    #[test]
    fn expression_predicate_evaluates_arithmetic_and_null_three_valued() {
        let schema = vec![("cpu".to_owned(), ColumnType::Float64)];
        let col = ColumnData::Float64(vec![10.0, 20.0, f64::NAN]);
        let cols = vec![Some(&col)];
        let expr = SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column("cpu".to_owned())),
                op: BinaryOp::Add,
                right: Box::new(SqlExpr::Literal(Value::Integer(1))),
            }),
            op: BinaryOp::Gt,
            right: Box::new(SqlExpr::Literal(Value::Integer(15))),
        };
        let filter = ScanFilter {
            field: String::new(),
            op: FilterOp::Expr,
            value: Value::Null,
            clauses: Vec::new(),
            expr: Some(expr),
        };
        let mask = eval_expr_truth_mask(&filter, &schema, &cols, &|_| None, 3)
            .expect("expression predicate should evaluate");
        assert_eq!(mask.true_mask[0] & 0b111, 0b010);
        assert_eq!(mask.unknown_mask[0] & 0b111, 0b100);
    }
}
