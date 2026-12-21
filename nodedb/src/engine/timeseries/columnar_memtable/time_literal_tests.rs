use super::*;
use nodedb_types::InstantKind;

/// `2020-03-05T10:00:00Z` in epoch milliseconds.
const EARLY_MS: i64 = 1_583_402_400_000;

const NAIVE: TimeKind = TimeKind::Instant(InstantKind::Naive);
const UTC: TimeKind = TimeKind::Instant(InstantKind::Utc);

fn early() -> NdbDateTime {
    NdbDateTime::from_micros(EARLY_MS * 1_000)
}

#[test]
fn an_instant_column_lowers_typed_instants_of_either_tag() {
    for kind in [NAIVE, UTC] {
        assert_eq!(
            kind.literal_ms(&Value::NaiveDateTime(early())),
            Some(EARLY_MS)
        );
        assert_eq!(kind.literal_ms(&Value::DateTime(early())), Some(EARLY_MS));
    }
}

#[test]
fn an_instant_column_parses_datetime_text() {
    assert_eq!(
        NAIVE.literal_ms(&Value::String("2020-03-05 10:00:00".into())),
        Some(EARLY_MS)
    );
    assert_eq!(
        UTC.literal_ms(&Value::String("2020-03-05T10:00:00Z".into())),
        Some(EARLY_MS)
    );
    assert_eq!(NAIVE.literal_ms(&Value::String("not a date".into())), None);
}

/// A bare number carries no unit, so it is not an instant literal.
#[test]
fn an_instant_column_refuses_numbers_and_other_kinds() {
    for value in [
        Value::Integer(EARLY_MS),
        Value::Float(EARLY_MS as f64),
        Value::String(EARLY_MS.to_string()),
        Value::Null,
        Value::Bool(true),
        Value::Array(vec![Value::Integer(EARLY_MS)]),
    ] {
        assert_eq!(NAIVE.literal_ms(&value), None, "{value:?}");
    }
}

#[test]
fn a_millis_column_lowers_integers_and_truncates_finite_floats() {
    assert_eq!(TimeKind::Millis.literal_ms(&Value::Integer(42)), Some(42));
    assert_eq!(TimeKind::Millis.literal_ms(&Value::Float(42.9)), Some(42));
    assert_eq!(TimeKind::Millis.literal_ms(&Value::Float(-1.5)), Some(-1));
    assert_eq!(TimeKind::Millis.literal_ms(&Value::Float(f64::NAN)), None);
    assert_eq!(
        TimeKind::Millis.literal_ms(&Value::Float(f64::INFINITY)),
        None
    );
}

#[test]
fn a_millis_column_refuses_instants_and_other_kinds() {
    for value in [
        Value::NaiveDateTime(early()),
        Value::DateTime(early()),
        Value::String("42".into()),
        Value::Null,
        Value::Bool(true),
    ] {
        assert_eq!(TimeKind::Millis.literal_ms(&value), None, "{value:?}");
    }
}

#[test]
fn a_millis_column_parses_datetime_text_to_its_millisecond_count() {
    let value = Value::String("2020-03-05 10:00:00".into());
    assert_eq!(
        TimeKind::Millis.literal_ms(&value),
        Some(early().unix_millis())
    );
}

#[test]
fn a_cell_reads_back_as_its_kind() {
    assert_eq!(
        NAIVE.cell_value(EARLY_MS).expect("in range"),
        Value::NaiveDateTime(early())
    );
    assert_eq!(
        UTC.cell_value(EARLY_MS).expect("in range"),
        Value::DateTime(early())
    );
    assert_eq!(
        TimeKind::Millis.cell_value(EARLY_MS).expect("an integer"),
        Value::Integer(EARLY_MS)
    );
    assert!(NAIVE.cell_value(i64::MAX).is_err());
}

/// A cell written by `cell_value` lowers back to the milliseconds it was
/// written from, on every kind.
#[test]
fn cell_value_and_literal_ms_round_trip() {
    for kind in [NAIVE, UTC, TimeKind::Millis] {
        let cell = kind.cell_value(EARLY_MS).expect("in range");
        assert_eq!(kind.literal_ms(&cell), Some(EARLY_MS), "{kind:?}");
    }
}
