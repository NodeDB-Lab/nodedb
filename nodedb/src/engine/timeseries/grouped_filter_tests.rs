use super::*;
use crate::engine::timeseries::columnar_memtable::{Cells, NULL_SYMBOL_ID, TimeKind};

#[test]
fn kleene_not_excludes_null_float_rows() {
    let schema = vec![("v".to_string(), ColumnType::Float64)];
    let mut cells = Cells::from(vec![10.0]);
    cells.push(None);
    cells.push(Some(5.0));
    let col = ColumnData::Float64(cells);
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
    let col = ColumnData::Float64(vec![1.0, 2.0].into());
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
    let err =
        eval_rls_then_where_bitmask(&[admit_one_rls], &[invalid_where], &schema, &cols, &sym, 2);
    assert!(err.is_err(), "visible batch must surface WHERE errors");
}

#[test]
fn unlowerable_rls_predicate_errors_and_skips_where() {
    let schema = vec![("v".to_string(), ColumnType::Float64)];
    let col = ColumnData::Float64(vec![1.0, 2.0].into());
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

    let err = eval_rls_then_where_bitmask(&[like_rls], &[invalid_where], &schema, &cols, &sym, 2)
        .expect_err("unlowerable RLS predicate must fail closed with error");
    assert_ne!(err.field, "missing_col");
}

/// The mask `op value` keeps over an integer, a time and a float column whose
/// rows are `5`, NULL, `0`.
fn kept(op: FilterOp, value: Value) -> [u64; 3] {
    fn cells<T: Copy + Default>(first: T, zero: T) -> Cells<T> {
        let mut cells = Cells::default();
        cells.push(Some(first));
        cells.push(None);
        cells.push(Some(zero));
        cells
    }
    let columns = [
        (ColumnType::Int64, ColumnData::Int64(cells(5, 0))),
        (
            ColumnType::Timestamp(TimeKind::Millis),
            ColumnData::Timestamp(cells(5, 0)),
        ),
        (ColumnType::Float64, ColumnData::Float64(cells(5.0, 0.0))),
    ];
    columns.map(|(ty, column)| {
        let value = match (ty, &value) {
            (ColumnType::Float64, Value::Integer(n)) => Value::Float(*n as f64),
            _ => value.clone(),
        };
        let filter = ScanFilter {
            field: "v".into(),
            op,
            value,
            clauses: Vec::new(),
            expr: None,
        };
        let schema = vec![("v".to_string(), ty)];
        let mask =
            eval_filters_to_bitmask(&[filter], &schema, &[Some(&column)], &|_| None, 3).unwrap();
        mask[0] & 0b111
    })
}

/// A NULL number or time cell matches `IS NULL` alone, and a stored `0`
/// matches comparisons alone. Rejects a NULL that compares as `0`: `= 0` then
/// keeps row 1 (`0b110`), `< 5` keeps it, and `IS NULL` keeps nothing.
///
/// Mutation: make `known_mask` answer `bitmask_all` for a number column.
#[test]
fn a_null_number_cell_is_unknown_to_every_comparison() {
    assert_eq!(kept(FilterOp::IsNull, Value::Null), [0b010; 3]);
    assert_eq!(kept(FilterOp::IsNotNull, Value::Null), [0b101; 3]);
    assert_eq!(kept(FilterOp::Eq, Value::Integer(0)), [0b100; 3]);
    assert_eq!(kept(FilterOp::Ne, Value::Integer(5)), [0b100; 3]);
    assert_eq!(kept(FilterOp::Lt, Value::Integer(5)), [0b100; 3]);
    assert_eq!(kept(FilterOp::Gte, Value::Integer(0)), [0b101; 3]);
}

#[test]
fn missing_symbol_dict_evaluates_as_unknown() {
    let schema = vec![
        ("tag".to_string(), ColumnType::Symbol),
        ("v".to_string(), ColumnType::Float64),
    ];
    let tag_col = ColumnData::Symbol(vec![NULL_SYMBOL_ID, NULL_SYMBOL_ID]);
    let val_col = ColumnData::Float64(vec![1.0, 5.0].into());
    let cols = vec![Some(&tag_col), Some(&val_col)];
    let no_sym = |_: usize| None;

    let tag_eq = ScanFilter {
        field: "tag".into(),
        op: FilterOp::Eq,
        value: Value::String("a".into()),
        clauses: Vec::new(),
        expr: None,
    };
    let tag_ne = ScanFilter {
        field: "tag".into(),
        op: FilterOp::Ne,
        value: Value::String("a".into()),
        clauses: Vec::new(),
        expr: None,
    };
    let not_tag_eq = ScanFilter {
        field: String::new(),
        op: FilterOp::Not,
        value: Value::Null,
        clauses: vec![vec![tag_eq.clone()]],
        expr: None,
    };
    let or_with_v = ScanFilter {
        field: String::new(),
        op: FilterOp::Or,
        value: Value::Null,
        clauses: vec![
            vec![tag_eq.clone()],
            vec![ScanFilter {
                field: "v".into(),
                op: FilterOp::Eq,
                value: Value::Float(5.0),
                clauses: Vec::new(),
                expr: None,
            }],
        ],
        expr: None,
    };
    let tag_gt = ScanFilter {
        field: "tag".into(),
        op: FilterOp::Gt,
        value: Value::String("a".into()),
        clauses: Vec::new(),
        expr: None,
    };

    assert_eq!(
        eval_filters_to_bitmask(std::slice::from_ref(&tag_eq), &schema, &cols, &no_sym, 2).unwrap()
            [0]
            & 0b11,
        0
    );
    assert_eq!(
        eval_filters_to_bitmask(&[tag_ne], &schema, &cols, &no_sym, 2).unwrap()[0] & 0b11,
        0
    );
    assert_eq!(
        eval_filters_to_bitmask(&[not_tag_eq], &schema, &cols, &no_sym, 2).unwrap()[0] & 0b11,
        0
    );
    assert_eq!(
        eval_filters_to_bitmask(&[or_with_v], &schema, &cols, &no_sym, 2).unwrap()[0] & 0b11,
        0b10
    );
    assert_eq!(
        eval_rls_then_where_bitmask(&[tag_eq], &[], &schema, &cols, &no_sym, 2).unwrap()[0] & 0b11,
        0
    );
    assert!(eval_filters_to_bitmask(&[tag_gt], &schema, &cols, &no_sym, 2).is_err());
}

/// A stored symbol with no dictionary is an error, never an unmatched row.
#[test]
fn a_stored_symbol_without_its_dictionary_is_refused() {
    let schema = vec![("tag".to_string(), ColumnType::Symbol)];
    let tag_col = ColumnData::Symbol(vec![NULL_SYMBOL_ID, 0]);
    let cols = vec![Some(&tag_col)];
    let tag_eq = ScanFilter {
        field: "tag".into(),
        op: FilterOp::Eq,
        value: Value::String("a".into()),
        clauses: Vec::new(),
        expr: None,
    };
    let no_sym = |_: usize| None;
    assert!(eval_filters_to_bitmask(&[tag_eq], &schema, &cols, &no_sym, 2).is_err());
}
