use super::*;

#[test]
fn null_and_empty_symbols_differ() {
    let mut dict = SymbolDictionary::new();
    let empty = dict.resolve("", 10).expect("intern");
    assert_eq!(
        key_cell(
            ColumnType::Symbol,
            u64::from(empty),
            true,
            Some(&dict),
            None
        ),
        GroupCell::Text(String::new())
    );
    assert_eq!(
        key_cell(
            ColumnType::Symbol,
            u64::from(u32::MAX),
            true,
            Some(&dict),
            None
        ),
        GroupCell::Null
    );
}

#[test]
fn an_absent_column_and_a_nan_are_null() {
    assert_eq!(
        key_cell(ColumnType::Int64, 0, false, None, None),
        GroupCell::Null
    );
    assert_eq!(
        key_cell(ColumnType::Float64, f64::NAN.to_bits(), true, None, None),
        GroupCell::Null
    );
    assert_eq!(
        key_cell(ColumnType::Int64, (-1i64) as u64, true, None, None),
        GroupCell::Int(-1)
    );
}
