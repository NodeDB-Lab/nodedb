use rust_decimal::Decimal;

use super::*;

fn rows_of(cells: Vec<Value>) -> Vec<ShapedRow> {
    cells
        .into_iter()
        .map(|cell| [("s".to_string(), cell)].into_iter().collect())
        .collect()
}

fn fit(ty: DdlColType, cells: Vec<Value>) -> crate::Result<Vec<Value>> {
    let mut rows = rows_of(cells);
    fit_integer_cells(&["s".to_string()], &[ty], &mut rows)?;
    Ok(rows.into_iter().filter_map(|mut r| r.remove("s")).collect())
}

#[test]
fn a_bigint_cell_past_the_range_is_out_of_range() {
    let past = Decimal::from(i64::MAX) + Decimal::ONE;
    let err = fit(DdlColType::Int8, vec![Value::Decimal(past)]).unwrap_err();
    assert!(
        matches!(&err, crate::Error::NumericValueOutOfRange { detail } if detail == "bigint out of range"),
        "{err:?}"
    );
}

#[test]
fn a_whole_decimal_in_range_becomes_an_integer() {
    assert_eq!(
        fit(
            DdlColType::Int8,
            vec![
                Value::Decimal(Decimal::from(i64::MAX)),
                Value::Integer(5),
                Value::Null
            ]
        )
        .unwrap(),
        vec![Value::Integer(i64::MAX), Value::Integer(5), Value::Null]
    );
    assert!(
        fit(
            DdlColType::Int4,
            vec![Value::Integer(i64::from(i32::MAX) + 1)]
        )
        .is_err()
    );
}

#[test]
fn numeric_and_text_columns_keep_their_cells() {
    let past = Decimal::from(i64::MAX) + Decimal::ONE;
    assert_eq!(
        fit(DdlColType::Numeric, vec![Value::Decimal(past)]).unwrap(),
        vec![Value::Decimal(past)]
    );
    assert_eq!(
        fit(DdlColType::Text, vec![Value::Decimal(past)]).unwrap(),
        vec![Value::Decimal(past)]
    );
}
