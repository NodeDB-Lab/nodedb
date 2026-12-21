use std::borrow::Cow;

use nodedb_types::datetime::NdbDateTime;

use super::*;
use crate::engine::timeseries::ilp::parse_batch;

const COLLECTION: &str = "c";

fn rule(bitemporal: bool, origin: RowOrigin) -> IngestTemporal<'static> {
    IngestTemporal {
        collection: COLLECTION,
        bitemporal,
        origin,
    }
}

fn write() -> IngestTemporal<'static> {
    rule(true, RowOrigin::Write)
}

fn ms(name: &str, at: i64) -> (&str, TemporalCell) {
    (name, TemporalCell::Ms(at))
}

#[test]
fn integer_bounds_give_the_interval() {
    let bounds = write()
        .row_bounds([ms("v", 1), ms(TS_VALID_FROM, 10), ms(TS_VALID_UNTIL, 20)])
        .expect("admitted");
    assert_eq!(bounds.from_ms, Some(10));
    assert_eq!(bounds.until_ms, Some(20));
    let open = write()
        .row_bounds([ms(TS_VALID_FROM, 10)])
        .expect("admitted");
    assert_eq!(open.until_or_max(), i64::MAX);
    let none = write().row_bounds([ms("v", 1)]).expect("admitted");
    assert_eq!(
        (none.valid_from_or_min(), none.until_or_max()),
        (i64::MIN, i64::MAX)
    );
}

#[test]
fn an_empty_interval_is_refused() {
    for (from, until) in [(5, 5), (6, 5)] {
        let err = write()
            .row_bounds([ms(TS_VALID_FROM, from), ms(TS_VALID_UNTIL, until)])
            .expect_err("refused");
        assert!(
            matches!(err, ValidTimeWriteError::EmptyInterval { .. }),
            "{err}"
        );
    }
}

#[test]
fn until_without_from_is_refused_as_the_planner_refuses_it() {
    let err = write()
        .row_bounds([ms(TS_VALID_UNTIL, 5)])
        .expect_err("refused");
    assert!(
        matches!(err, ValidTimeWriteError::UntilWithoutFrom { .. }),
        "{err}"
    );
}

#[test]
fn a_value_that_is_not_a_time_is_refused_with_its_kind() {
    let err = write()
        .row_bounds([(TS_VALID_FROM, value_time(&Value::String("soon".into())))])
        .expect_err("refused");
    assert!(
        matches!(
            err,
            ValidTimeWriteError::NotATime { ref column, ref found, ref collection }
                if column == TS_VALID_FROM && found == "string" && collection == COLLECTION
        ),
        "{err}"
    );
}

#[test]
fn a_typed_instant_converts_to_its_millisecond() {
    let at = NdbDateTime::from_millis(1_705_276_800_000).expect("in range");
    assert_eq!(
        value_time(&Value::DateTime(at)),
        TemporalCell::Ms(1_705_276_800_000)
    );
    assert_eq!(
        value_time(&Value::Float(1.0)),
        TemporalCell::NotATime("float")
    );
}

#[test]
fn the_system_column_is_refused_unless_the_row_is_a_stored_version() {
    for bitemporal in [false, true] {
        let err = rule(bitemporal, RowOrigin::Write)
            .row_bounds([ms(TS_SYSTEM, 7)])
            .expect_err("refused");
        assert!(
            matches!(err, ValidTimeWriteError::SystemColumn { .. }),
            "{err}"
        );
        rule(bitemporal, RowOrigin::Stored)
            .row_bounds([ms(TS_SYSTEM, 7)])
            .expect("a stored version keeps its stamp");
    }
}

#[test]
fn a_stored_system_stamp_that_is_not_a_time_is_refused() {
    for bitemporal in [false, true] {
        let stored = rule(bitemporal, RowOrigin::Stored);
        for (value, kind) in [
            (Value::Float(7.5), "float"),
            (Value::String("7".into()), "string"),
        ] {
            let err = stored
                .row_bounds([(TS_SYSTEM, value_time(&value))])
                .expect_err("refused");
            assert!(
                matches!(
                    err,
                    ValidTimeWriteError::NotATime { ref column, ref found, .. }
                        if column == TS_SYSTEM && found == kind
                ),
                "{err}"
            );
        }
    }
}

/// A stored version's temporal cells are required `Int64` columns, so a
/// null cell is never a stored stamp. It is refused, never read as absent.
#[test]
fn a_stored_null_temporal_cell_is_refused() {
    let stored = rule(true, RowOrigin::Stored);
    for column in [TS_SYSTEM, TS_VALID_FROM, TS_VALID_UNTIL] {
        let err = stored
            .row_bounds([(column, value_time(&Value::Null))])
            .expect_err("refused");
        assert!(
            matches!(
                err,
                ValidTimeWriteError::NotATime { column: ref named, .. } if named == column
            ),
            "{err}"
        );
    }
}

#[test]
fn a_stored_ilp_line_with_a_system_stamp_that_is_not_a_time_is_refused() {
    let parsed = parse_batch(
        "m _ts_system=7i 1\n\
         m _ts_system=7u 1\n\
         m _ts_system=7.5 1\n\
         m _ts_system=\"7\" 1\n\
         m _ts_system=t 1\n\
         m,_ts_system=7 v=1 1",
    )
    .expect("valid ILP");
    let lines = parsed.lines();
    let stored = rule(true, RowOrigin::Stored);
    for line in &lines[..2] {
        stored.line_bounds(line).expect("an integer stamp");
    }
    for (line, kind) in lines[2..]
        .iter()
        .zip(["float", "string", "boolean", "a tag"])
    {
        let err = stored.line_bounds(line).expect_err("refused");
        assert!(
            matches!(
                err,
                ValidTimeWriteError::NotATime { ref column, ref found, .. }
                    if column == TS_SYSTEM && found == kind
            ),
            "{err}"
        );
    }
}

#[test]
fn a_stored_version_keeps_its_empty_interval_but_not_a_bad_kind() {
    let stored = rule(true, RowOrigin::Stored);
    let bounds = stored
        .row_bounds([ms(TS_VALID_FROM, 5), ms(TS_VALID_UNTIL, 5)])
        .expect("an ended version's interval");
    assert_eq!((bounds.from_ms, bounds.until_ms), (Some(5), Some(5)));
    let err = stored
        .row_bounds([(TS_VALID_UNTIL, TemporalCell::NotATime("bool"))])
        .expect_err("refused");
    assert!(matches!(err, ValidTimeWriteError::NotATime { .. }), "{err}");
}

#[test]
fn a_collection_without_valid_time_refuses_the_columns() {
    let err = rule(false, RowOrigin::Write)
        .row_bounds([ms(TS_VALID_FROM, 5)])
        .expect_err("refused");
    assert!(
        matches!(
            err,
            ValidTimeWriteError::NotBitemporal { ref column, .. } if column == TS_VALID_FROM
        ),
        "{err}"
    );
}

#[test]
fn an_ilp_line_takes_only_integer_bounds() {
    let parsed = parse_batch(
        "m _ts_valid_from=10i,_ts_valid_until=20u 1\n\
         m _ts_valid_from=1.5 1\n\
         m _ts_valid_from=\"x\" 1\n\
         m _ts_valid_from=t 1\n\
         m,_ts_valid_from=x v=1 1",
    )
    .expect("valid ILP");
    let lines = parsed.lines();
    let bounds = write().line_bounds(&lines[0]).expect("admitted");
    assert_eq!((bounds.from_ms, bounds.until_ms), (Some(10), Some(20)));
    for (line, kind) in lines[1..]
        .iter()
        .zip(["float", "string", "boolean", "a tag"])
    {
        let err = write().line_bounds(line).expect_err("refused");
        assert!(
            matches!(err, ValidTimeWriteError::NotATime { ref found, .. } if found == kind),
            "{err}"
        );
    }
}

#[test]
fn a_merged_row_with_an_empty_interval_is_refused() {
    use nodedb_types::columnar::{ColumnDef, ColumnType};
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required(TS_SYSTEM, ColumnType::Int64),
        ColumnDef::required(TS_VALID_FROM, ColumnType::Int64),
        ColumnDef::required(TS_VALID_UNTIL, ColumnType::Int64),
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
    ])
    .expect("valid schema");
    let row = |from: i64, until: i64| {
        vec![
            Value::Integer(1),
            Value::Integer(from),
            Value::Integer(until),
            Value::Integer(7),
        ]
    };
    check_merged_interval(COLLECTION, &schema, &row(10, 20)).expect("ordered");
    let err = check_merged_interval(COLLECTION, &schema, &row(10, 5)).expect_err("refused");
    assert!(
        matches!(err, ValidTimeWriteError::EmptyInterval { .. }),
        "{err}"
    );
}

#[test]
fn an_unsigned_field_past_i64_max_is_not_a_time() {
    let value = FieldValue::UInt(u64::MAX);
    assert!(matches!(field_time(&value), TemporalCell::NotATime(_)));
    let text = FieldValue::Str(Cow::Borrowed("5"));
    assert_eq!(field_time(&text), TemporalCell::NotATime("string"));
}
