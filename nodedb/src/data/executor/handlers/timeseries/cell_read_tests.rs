use super::*;

#[test]
fn a_column_of_the_wrong_shape_is_an_error() {
    let data = ColumnData::Float64(vec![1.0].into());
    assert!(matches!(
        read_ts_cell(&data, ColumnType::Int64, "n", None, 0),
        Err(TsCellError::TypeMismatch { .. })
    ));
}

#[test]
fn a_row_past_the_column_is_an_error() {
    let data = ColumnData::Int64(vec![1].into());
    assert!(matches!(
        read_ts_cell(&data, ColumnType::Int64, "n", None, 1),
        Err(TsCellError::RowOutOfRange { row: 1, .. })
    ));
}

#[test]
fn a_symbol_the_dictionary_lacks_is_an_error_and_the_null_id_is_null() {
    let data = ColumnData::Symbol(vec![7, NULL_SYMBOL_ID]);
    assert!(matches!(
        read_ts_cell(&data, ColumnType::Symbol, "tag", None, 0),
        Err(TsCellError::UnknownSymbol { id: 7, .. })
    ));
    assert_eq!(
        read_ts_cell(&data, ColumnType::Symbol, "tag", None, 1).expect("null"),
        TsCell::Null
    );
}

/// Only a cell stored NULL reads NULL. A stored `0` and a stored NaN read as
/// values. Rejects `Int(0)` for a NULL integer and `Null` for a NaN.
///
/// Mutation: read `v.values().get(row)` in the `Int64` arm of `read_ts_cell`.
#[test]
fn a_null_cell_is_null_and_a_zero_or_nan_is_a_value() {
    let kind = TimeKind::Millis;
    for ty in [
        ColumnType::Int64,
        ColumnType::Float64,
        ColumnType::Timestamp(kind),
    ] {
        let nulls = ColumnData::nulls(ty, 1);
        assert_eq!(
            read_ts_cell(&nulls, ty, "v", None, 0).expect("null"),
            TsCell::Null
        );
    }
    let zero = ColumnData::Int64(vec![0].into());
    assert_eq!(
        read_ts_cell(&zero, ColumnType::Int64, "v", None, 0).expect("zero"),
        TsCell::Int(0)
    );
    let nan = ColumnData::Float64(vec![f64::NAN].into());
    assert!(matches!(
        read_ts_cell(&nan, ColumnType::Float64, "v", None, 0).expect("nan"),
        TsCell::Float(f) if f.is_nan()
    ));
}
