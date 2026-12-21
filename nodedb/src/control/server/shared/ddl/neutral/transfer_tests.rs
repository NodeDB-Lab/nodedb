use super::*;

fn dec(text: &str) -> Decimal {
    text.parse().expect("test decimal parses")
}

#[test]
fn a_decimal_field_takes_an_exact_amount() {
    for (text, expected) in [
        ("30", "30"),
        ("0.1", "0.1"),
        ("12.345", "12.345"),
        ("1.5e2", "150"),
    ] {
        assert_eq!(
            parse_amount(text, "balance", true).expect(text),
            TransferAmount::Decimal(dec(expected)),
            "{text}"
        );
    }
}

#[test]
fn a_decimal_field_refuses_an_amount_no_decimal_holds() {
    let err = parse_amount("1e40", "balance", true).expect_err("past the Decimal range");
    assert_eq!(err.sqlstate, "22003");
}

#[test]
fn other_fields_take_a_float_amount() {
    assert_eq!(
        parse_amount("2.5", "balance", false).expect("float"),
        TransferAmount::Float(2.5)
    );
}

#[test]
fn text_that_is_no_finite_number_is_refused() {
    for text in ["abc", "NaN", "inf", ""] {
        for decimal_field in [true, false] {
            let err = parse_amount(text, "balance", decimal_field).expect_err(text);
            assert_eq!(err.sqlstate, "42601", "{text}");
        }
    }
}
