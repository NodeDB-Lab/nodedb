use super::*;

#[test]
fn a_column_of_the_wrong_shape_is_an_error() {
    let data = ColumnData::Float64(vec![1.0]);
    assert!(matches!(
        read_ts_cell(&data, ColumnType::Int64, "n", None, 0),
        Err(TsCellError::TypeMismatch { .. })
    ));
}

#[test]
fn a_row_past_the_column_is_an_error() {
    let data = ColumnData::Int64(vec![1]);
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

#[test]
fn a_nan_float_is_null() {
    let data = ColumnData::Float64(vec![f64::NAN, 2.5]);
    assert_eq!(
        read_ts_cell(&data, ColumnType::Float64, "v", None, 0).expect("null"),
        TsCell::Null
    );
    assert_eq!(
        read_ts_cell(&data, ColumnType::Float64, "v", None, 1).expect("float"),
        TsCell::Float(2.5)
    );
}
