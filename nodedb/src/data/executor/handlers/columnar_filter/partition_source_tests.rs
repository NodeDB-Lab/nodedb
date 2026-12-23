use super::*;
use crate::bridge::scan_filter::{FilterOp, ScanFilter};
use nodedb_types::timeseries::SymbolDictionary;

use super::super::{eval_filters_bitmask, eval_filters_sparse};

/// Every row of `0..row_count` through the sparse evaluator.
fn eval_filters_dense(
    src: &dyn super::super::ColumnarSource,
    filters: &[ScanFilter],
    row_count: usize,
) -> Option<Vec<bool>> {
    let indices: Vec<u32> = (0..row_count as u32).collect();
    eval_filters_sparse(src, filters, &indices)
}

#[test]
fn dict_dense_eq_filter() {
    let dictionary: Vec<String> = vec!["web-1".into(), "web-2".into(), "db-1".into()];
    let mut reverse = std::collections::HashMap::new();
    reverse.insert("web-1".to_string(), 0u32);
    reverse.insert("web-2".to_string(), 1u32);
    reverse.insert("db-1".to_string(), 2u32);
    // 6 rows: web-1, web-2, db-1, web-1, web-2, db-1
    let ids: Vec<u32> = vec![0, 1, 2, 0, 1, 2];
    let valid: Vec<bool> = vec![true, true, true, true, true, true];

    let schema = vec![("host".into(), ColumnType::Symbol)];
    let columns = vec![Some(ColumnData::DictEncoded {
        ids: ids.clone(),
        dictionary: dictionary.clone(),
        reverse: reverse.clone(),
        valid: valid.clone(),
    })];

    let src = PartitionColumns {
        schema: &schema,
        columns: &columns,
        sym_dicts: &std::collections::HashMap::new(),
    };

    let f = ScanFilter {
        field: "host".into(),
        op: FilterOp::Eq,
        value: nodedb_types::Value::String("web-1".into()),
        clauses: vec![],
        expr: None,
    };
    let mask = eval_filters_dense(&src, &[f], 6).unwrap();
    let passing: usize = mask.iter().filter(|&&b| b).count();
    assert_eq!(passing, 2); // indices 0 and 3
    assert!(mask[0] && mask[3]);
    assert!(!mask[1] && !mask[2] && !mask[4] && !mask[5]);
}

#[test]
fn dict_dense_eq_not_in_dict() {
    let dictionary: Vec<String> = vec!["a".into(), "b".into()];
    let mut reverse = std::collections::HashMap::new();
    reverse.insert("a".to_string(), 0u32);
    reverse.insert("b".to_string(), 1u32);
    let ids = vec![0u32, 1, 0, 1];
    let valid = vec![true; 4];

    let schema = vec![("col".into(), ColumnType::Symbol)];
    let columns = vec![Some(ColumnData::DictEncoded {
        ids,
        dictionary,
        reverse,
        valid,
    })];
    let src = PartitionColumns {
        schema: &schema,
        columns: &columns,
        sym_dicts: &std::collections::HashMap::new(),
    };

    let f = ScanFilter {
        field: "col".into(),
        op: FilterOp::Eq,
        value: nodedb_types::Value::String("z".into()),
        clauses: vec![],
        expr: None,
    };
    let mask = eval_filters_dense(&src, &[f], 4).unwrap();
    assert!(mask.iter().all(|&b| !b));
}

#[test]
fn dict_dense_contains_filter() {
    let dictionary: Vec<String> = vec!["web-1".into(), "web-2".into(), "db-1".into()];
    let mut reverse = std::collections::HashMap::new();
    reverse.insert("web-1".to_string(), 0u32);
    reverse.insert("web-2".to_string(), 1u32);
    reverse.insert("db-1".to_string(), 2u32);
    let ids = vec![0u32, 1, 2, 0, 1, 2];
    let valid = vec![true; 6];

    let schema = vec![("host".into(), ColumnType::Symbol)];
    let columns = vec![Some(ColumnData::DictEncoded {
        ids,
        dictionary,
        reverse,
        valid,
    })];
    let src = PartitionColumns {
        schema: &schema,
        columns: &columns,
        sym_dicts: &std::collections::HashMap::new(),
    };

    let f = ScanFilter {
        field: "host".into(),
        op: FilterOp::Contains,
        value: nodedb_types::Value::String("web".into()),
        clauses: vec![],
        expr: None,
    };
    let mask = eval_filters_dense(&src, &[f], 6).unwrap();
    let passing: usize = mask.iter().filter(|&&b| b).count();
    assert_eq!(passing, 4); // web-1 and web-2 rows
}

#[test]
fn dict_bitmask_eq_filter() {
    let dictionary: Vec<String> = vec!["alpha".into(), "beta".into()];
    let mut reverse = std::collections::HashMap::new();
    reverse.insert("alpha".to_string(), 0u32);
    reverse.insert("beta".to_string(), 1u32);
    // 8 rows alternating alpha/beta
    let ids: Vec<u32> = (0..8).map(|i| i % 2).collect();
    let valid = vec![true; 8];

    let schema = vec![("tag".into(), ColumnType::Symbol)];
    let columns = vec![Some(ColumnData::DictEncoded {
        ids,
        dictionary,
        reverse,
        valid,
    })];
    let src = PartitionColumns {
        schema: &schema,
        columns: &columns,
        sym_dicts: &std::collections::HashMap::new(),
    };

    let f = ScanFilter {
        field: "tag".into(),
        op: FilterOp::Eq,
        value: nodedb_types::Value::String("alpha".into()),
        clauses: vec![],
        expr: None,
    };
    let bm = eval_filters_bitmask(&src, &[f], 8).unwrap();
    // bits 0,2,4,6 should be set (alpha rows)
    let indices = nodedb_query::simd_filter::bitmask_to_indices(&bm);
    assert_eq!(indices, vec![0u32, 2, 4, 6]);
}

#[test]
fn dict_bitmask_ne_filter() {
    let dictionary: Vec<String> = vec!["x".into(), "y".into()];
    let mut reverse = std::collections::HashMap::new();
    reverse.insert("x".to_string(), 0u32);
    reverse.insert("y".to_string(), 1u32);
    let ids: Vec<u32> = vec![0, 1, 0, 0, 1];
    let valid = vec![true; 5];

    let schema = vec![("tag".into(), ColumnType::Symbol)];
    let columns = vec![Some(ColumnData::DictEncoded {
        ids,
        dictionary,
        reverse,
        valid,
    })];
    let src = PartitionColumns {
        schema: &schema,
        columns: &columns,
        sym_dicts: &std::collections::HashMap::new(),
    };

    let f = ScanFilter {
        field: "tag".into(),
        op: FilterOp::Ne,
        value: nodedb_types::Value::String("y".into()),
        clauses: vec![],
        expr: None,
    };
    let bm = eval_filters_bitmask(&src, &[f], 5).unwrap();
    let indices = nodedb_query::simd_filter::bitmask_to_indices(&bm);
    assert_eq!(indices, vec![0u32, 2, 3]); // rows with "x"
}

#[test]
fn dict_null_rows_excluded() {
    let dictionary: Vec<String> = vec!["a".into()];
    let mut reverse = std::collections::HashMap::new();
    reverse.insert("a".to_string(), 0u32);
    let ids = vec![0u32, 0, 0, 0];
    // Row 1 and 3 are null.
    let valid = vec![true, false, true, false];

    let schema = vec![("col".into(), ColumnType::Symbol)];
    let columns = vec![Some(ColumnData::DictEncoded {
        ids,
        dictionary,
        reverse,
        valid,
    })];
    let src = PartitionColumns {
        schema: &schema,
        columns: &columns,
        sym_dicts: &std::collections::HashMap::new(),
    };

    let f = ScanFilter {
        field: "col".into(),
        op: FilterOp::Eq,
        value: nodedb_types::Value::String("a".into()),
        clauses: vec![],
        expr: None,
    };
    let mask = eval_filters_dense(&src, &[f], 4).unwrap();
    // Only rows 0 and 2 are valid and match.
    assert_eq!(mask, vec![true, false, true, false]);
}

#[test]
fn partition_columns_adapter() {
    // Simulate sealed partition data.
    let schema = vec![
        (
            "timestamp".into(),
            ColumnType::Timestamp(crate::engine::timeseries::columnar_memtable::TimeKind::Millis),
        ),
        ("value".into(), ColumnType::Float64),
        ("host".into(), ColumnType::Symbol),
    ];
    let ts: Vec<i64> = (0..10).map(|i| i * 1000).collect();
    let vals: Vec<f64> = (0..10).map(|i| i as f64 * 100.0).collect();
    let sym_ids: Vec<u32> = (0..10).map(|i| (i % 2) as u32).collect(); // alternating 0, 1

    let columns: Vec<Option<ColumnData>> = vec![
        Some(ColumnData::Timestamp(ts.into())),
        Some(ColumnData::Float64(vals.into())),
        Some(ColumnData::Symbol(sym_ids)),
    ];

    let mut sym_dicts = std::collections::HashMap::new();
    let mut dict = SymbolDictionary::new();
    dict.resolve("alpha", u32::MAX); // id 0
    dict.resolve("beta", u32::MAX); // id 1
    sym_dicts.insert(2, dict);

    let src = PartitionColumns {
        schema: &schema,
        columns: &columns,
        sym_dicts: &sym_dicts,
    };

    let indices: Vec<u32> = (0..10).collect();

    // Filter: value > 500
    let f = ScanFilter {
        field: "value".into(),
        op: FilterOp::Gt,
        value: nodedb_types::Value::Float(500.0),
        clauses: vec![],
        expr: None,
    };
    let mask = eval_filters_sparse(&src, &[f], &indices).unwrap();
    let passing: usize = mask.iter().filter(|&&b| b).count();
    assert_eq!(passing, 4); // 600, 700, 800, 900

    // Filter: host = 'alpha'
    let f2 = ScanFilter {
        field: "host".into(),
        op: FilterOp::Eq,
        value: nodedb_types::Value::String("alpha".into()),
        clauses: vec![],
        expr: None,
    };
    let mask2 = eval_filters_sparse(&src, &[f2], &indices).unwrap();
    let passing2: usize = mask2.iter().filter(|&&b| b).count();
    assert_eq!(passing2, 5); // indices 0, 2, 4, 6, 8
}

/// A row past the end of a short column does not exist and matches no
/// operator, `ne` included.
#[test]
fn a_row_past_a_short_integer_column_matches_no_row() {
    use crate::engine::timeseries::columnar_memtable::TimeKind;

    for (ty, data) in [
        (ColumnType::Int64, ColumnData::Int64(vec![1, 2, 9].into())),
        (
            ColumnType::Timestamp(TimeKind::Millis),
            ColumnData::Timestamp(vec![1, 2, 9].into()),
        ),
    ] {
        let schema = vec![("n".into(), ty)];
        let columns = vec![Some(data)];
        let src = PartitionColumns {
            schema: &schema,
            columns: &columns,
            sym_dicts: &std::collections::HashMap::new(),
        };
        let f = ScanFilter {
            field: "n".into(),
            op: FilterOp::Ne,
            value: nodedb_types::Value::Integer(9),
            clauses: vec![],
            expr: None,
        };
        let bm = eval_filters_bitmask(&src, &[f], 100).unwrap();
        let indices = nodedb_query::simd_filter::bitmask_to_indices(&bm);
        assert_eq!(indices, vec![0u32, 1], "{ty:?}");
    }
}

/// A NULL number or time cell passes no comparison in either evaluator, and a
/// stored `0` does. Rows are `5`, NULL, `0`. Rejects row 1 under `= 0`,
/// `<> 5` and `< 5`, where the raw `0` under the NULL cell passes.
///
/// Mutation: test `cells.values()` in `mask_cells`, or drop the `known_mask`
/// term in the bitmask path.
#[test]
fn a_null_number_cell_passes_no_comparison() {
    use crate::engine::timeseries::columnar_memtable::{Cells, TimeKind};

    fn cells<T: Copy + Default>(rows: [Option<T>; 3]) -> Cells<T> {
        let mut cells = Cells::default();
        for cell in rows {
            cells.push(cell);
        }
        cells
    }
    let ints = || cells([Some(5), None, Some(0)]);
    for (ty, data) in [
        (ColumnType::Int64, ColumnData::Int64(ints())),
        (
            ColumnType::Timestamp(TimeKind::Millis),
            ColumnData::Timestamp(ints()),
        ),
        (
            ColumnType::Float64,
            ColumnData::Float64(cells([Some(5.0), None, Some(0.0)])),
        ),
    ] {
        let schema = vec![("n".into(), ty)];
        let columns = vec![Some(data)];
        let src = PartitionColumns {
            schema: &schema,
            columns: &columns,
            sym_dicts: &std::collections::HashMap::new(),
        };
        for (op, value) in [(FilterOp::Eq, 0), (FilterOp::Ne, 5), (FilterOp::Lt, 5)] {
            let f = ScanFilter {
                field: "n".into(),
                op,
                value: match ty {
                    ColumnType::Float64 => nodedb_types::Value::Float(value as f64),
                    _ => nodedb_types::Value::Integer(value),
                },
                clauses: vec![],
                expr: None,
            };
            let filters = [f];
            assert_eq!(
                eval_filters_sparse(&src, &filters, &[0, 1, 2]).unwrap(),
                vec![false, false, true],
                "sparse {ty:?} {op:?}"
            );
            let mask = eval_filters_bitmask(&src, &filters, 3).unwrap();
            assert_eq!(mask[0] & 0b111, 0b100, "bitmask {ty:?} {op:?}");
        }
    }
}
