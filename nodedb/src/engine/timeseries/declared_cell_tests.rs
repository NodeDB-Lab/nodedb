use std::borrow::Cow;

use super::*;

fn text(s: &str) -> FieldValue<'_> {
    FieldValue::Str(Cow::Borrowed(s))
}

#[test]
fn decimal_text_is_stored_exactly() {
    for literal in [
        "0.1000000000000000001",
        "12345678901234567.89",
        "-5",
        "1.50",
    ] {
        let cell = declared_cell("p", ColumnType::Decimal(None), &text(literal)).expect("decimal");
        assert_eq!(
            cell,
            Some(ColumnValue::decimal(
                Decimal::from_str_exact(literal).expect("literal")
            ))
        );
    }
    assert_eq!(
        declared_cell("p", ColumnType::Decimal(None), &FieldValue::Int(7)).expect("int"),
        Some(ColumnValue::decimal(Decimal::from(7)))
    );
}

#[test]
fn invalid_input_is_refused_with_its_type() {
    assert!(matches!(
        declared_cell("p", ColumnType::Decimal(None), &text("abc")),
        Err(DeclaredCellError::InvalidText {
            declared: "DECIMAL",
            ..
        })
    ));
    assert!(matches!(
        declared_cell("p", ColumnType::Decimal(None), &FieldValue::Float(0.1)),
        Err(DeclaredCellError::WrongKind { kind: "float", .. })
    ));
    assert!(matches!(
        declared_cell("d", ColumnType::Uuid, &text("not-a-uuid")),
        Err(DeclaredCellError::InvalidText {
            declared: "UUID",
            ..
        })
    ));
    assert!(matches!(
        declared_cell("d", ColumnType::Uuid, &FieldValue::Int(1)),
        Err(DeclaredCellError::WrongKind { .. })
    ));
    assert!(matches!(
        declared_cell("b", ColumnType::Bool, &text("true")),
        Err(DeclaredCellError::WrongKind { .. })
    ));
    assert!(matches!(
        crate::Error::from(
            declared_cell("p", ColumnType::Decimal(None), &text("abc")).expect_err("refused")
        ),
        crate::Error::InvalidTextRepresentation { .. }
    ));
}

#[test]
fn uuid_and_bool_fields_are_stored() {
    let id = "550E8400-E29B-41D4-A716-446655440000";
    let expected = *uuid::Uuid::parse_str(id).expect("uuid").as_bytes();
    assert_eq!(
        declared_cell("d", ColumnType::Uuid, &text(id)).expect("uuid"),
        Some(ColumnValue::Uuid(expected))
    );
    assert_eq!(
        declared_cell("b", ColumnType::Bool, &FieldValue::Bool(false)).expect("bool"),
        Some(ColumnValue::Bool(false))
    );
    assert_eq!(
        declared_cell("v", ColumnType::Float64, &FieldValue::Float(1.0)).expect("other"),
        None
    );
}

/// A line carrying a value its DECIMAL, UUID or BOOLEAN column does not
/// take is refused whole, and no cell of it is stored. A valid line of
/// the same batch lands with its exact values.
#[test]
fn an_invalid_line_is_refused_before_any_cell_is_stored() {
    use super::super::columnar_memtable::{
        ColumnarMemtable, ColumnarMemtableConfig, ColumnarSchema, TimeKind,
    };
    use super::super::ilp::parse_batch;
    use super::super::ilp_ingest::{ingest_batch, line_type_conflict};

    let schema = ColumnarSchema {
        columns: vec![
            ("timestamp".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("p".into(), ColumnType::Decimal(None)),
            ("d".into(), ColumnType::Uuid),
            ("ok".into(), ColumnType::Bool),
        ],
        timestamp_idx: 0,
        codecs: vec![nodedb_codec::ColumnCodec::Auto; 4],
    };
    let lines = parse_batch(
        "m p=\"abc\",d=\"550e8400-e29b-41d4-a716-446655440000\",ok=true 1000000000\n\
         m p=\"1.5\",d=\"not-a-uuid\",ok=true 2000000000\n\
         m p=0.1,ok=true 3000000000\n\
         m p=\"0.1000000000000000001\",d=\"550e8400-e29b-41d4-a716-446655440000\",ok=false 4000000000",
    )
    .expect("valid ILP batch")
    .into_lines();
    for line in &lines[..3] {
        assert!(line_type_conflict(&schema, line).is_some());
    }
    assert_eq!(line_type_conflict(&schema, &lines[3]), None);

    let mut mt = ColumnarMemtable::new(schema, ColumnarMemtableConfig::default());
    let mut catalog = nodedb_types::timeseries::SeriesCatalog::new();
    assert_eq!(
        ingest_batch(
            &mut mt,
            nodedb_types::DatabaseId::DEFAULT,
            &lines,
            &mut catalog,
            0
        ),
        (1, 3)
    );
    assert_eq!(mt.row_count(), 1);
    assert_eq!(
        mt.column(1).as_decimals(),
        &[Some(
            Decimal::from_str_exact("0.1000000000000000001").expect("decimal")
        )]
    );
    assert_eq!(mt.column(3).as_bools(), &[Some(false)]);
}

/// A `DECIMAL(5,2)` cell fits as a strict or columnar `DECIMAL(5,2)`
/// column fits it: rounded to two digits half away from zero, and refused
/// with SQLSTATE `22003` past three integer digits. A line field and a
/// staged `Value` take the same rule.
#[test]
fn a_typmod_fits_as_the_strict_engine_fits_it() {
    use nodedb_types::columnar::{ColumnDef, ColumnType as Strict, DecimalTypmod};

    let typmod = DecimalTypmod::new(5, 2).expect("typmod");
    let ts_type = ColumnType::Decimal(Some(TsDecimalTypmod::of(typmod)));
    let strict = ColumnDef::nullable("p", Strict::Decimal(Some(typmod)));
    for literal in ["1.005", "-1.005", "123.454", "999.994", "7"] {
        let input = Decimal::from_str_exact(literal).expect("literal");
        let expected =
            crate::data::executor::strict_format::coerce_value(&Value::Decimal(input), &strict)
                .expect("strict fits");
        let Value::Decimal(expected) = expected else {
            panic!("strict returned {expected:?}");
        };
        assert_eq!(
            declared_cell("p", ts_type, &text(literal)).expect("fits"),
            Some(ColumnValue::decimal(expected)),
            "{literal}"
        );
        assert_eq!(
            declared_value("p", ts_type, &Value::String(literal.into())).expect("fits"),
            Some(Value::Decimal(expected)),
            "{literal}"
        );
    }
    assert_eq!(
        declared_cell("p", ts_type, &text("1.005")).expect("fits"),
        Some(ColumnValue::decimal(
            Decimal::from_str_exact("1.01").expect("d")
        ))
    );
    for literal in ["1000", "999.995"] {
        assert!(matches!(
            crate::data::executor::strict_format::coerce_value(
                &Value::Decimal(Decimal::from_str_exact(literal).expect("literal")),
                &strict,
            ),
            Err(crate::Error::NumericValueOutOfRange { .. })
        ));
        let refused = declared_cell("p", ts_type, &text(literal)).expect_err("past p");
        assert!(matches!(refused, DeclaredCellError::OutOfRange { .. }));
        assert!(matches!(
            crate::Error::from(refused),
            crate::Error::NumericValueOutOfRange { .. }
        ));
    }
}

/// A decimal in a TEXT or SYMBOL column is its exact text. Text of those
/// columns is left as it is.
#[test]
fn a_decimal_in_a_text_column_is_its_text() {
    let decimal = Value::Decimal(Decimal::from_str_exact("1.50").expect("d"));
    for column_type in [ColumnType::Text, ColumnType::Symbol] {
        assert_eq!(
            declared_value("t", column_type, &decimal).expect("text"),
            Some(Value::String("1.50".into()))
        );
        assert_eq!(
            declared_value("t", column_type, &Value::String("007".into())).expect("text"),
            None
        );
    }
}
