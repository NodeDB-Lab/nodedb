// SPDX-License-Identifier: BUSL-1.1

//! The temporal-column rule of an ingest that skips the SQL planner.
//!
//! ILP, native and HTTP ingest, COPY and RESTORE store rows the planner
//! never sees. Each such row of a columnar or timeseries collection passes
//! [`IngestTemporal::row_bounds`] before anything is stored. The rule is the
//! planner's rule, and a refusal is the same `ValidTimeWriteError`.
//!
//! - `_ts_valid_from` / `_ts_valid_until` take integer milliseconds or a
//!   typed instant. Any other value is refused.
//! - The bounds pair and order as an INSERT's bounds do
//!   (`nodedb_sql::valid_time::row_interval`).
//! - A valid-time column on a collection without valid time is refused.
//! - `_ts_system` is refused. A stored version that RESTORE or a clone copy
//!   installs again keeps its own stamps. Its `_ts_system` takes integer
//!   milliseconds or a typed instant, and any other value is refused.

use nodedb_sql::valid_time::{ValidTimeWriteError, row_interval};
use nodedb_types::columnar::ColumnarSchema;
use nodedb_types::columnar::schema::{TS_SYSTEM, TS_VALID_FROM, TS_VALID_UNTIL};
use nodedb_types::value::Value;

use crate::engine::timeseries::declared_cell::field_kind;
use crate::engine::timeseries::ilp::{FieldValue, IlpLine};

/// Where an ingested row comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RowOrigin {
    /// A new row a client or the planner writes. It never names
    /// `_ts_system`, and its valid bounds pair and order as an INSERT's do.
    Write,
    /// A stored version that RESTORE or a clone copy installs again. It
    /// carries the stamps the version holds. An ended version's empty
    /// interval is one of them. Each stamp is still a time.
    Stored,
}

/// What one cell of a reserved temporal column holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TemporalCell {
    /// Milliseconds since the Unix epoch.
    Ms(i64),
    /// A value that is not a time. The text names its kind.
    NotATime(&'static str),
}

/// The valid bounds one ingested row names, in milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct RowBounds {
    /// `_ts_valid_from`, when the row names it.
    pub from_ms: Option<i64>,
    /// `_ts_valid_until`, when the row names it.
    pub until_ms: Option<i64>,
}

impl RowBounds {
    /// The first valid instant. A row without one is valid from all time.
    pub fn valid_from_or_min(&self) -> i64 {
        self.from_ms.unwrap_or(i64::MIN)
    }

    /// The end of validity. A row without one is valid for all time.
    pub fn until_or_max(&self) -> i64 {
        self.until_ms.unwrap_or(i64::MAX)
    }
}

/// The collection an ingest writes, and where its rows come from.
#[derive(Debug, Clone, Copy)]
pub(crate) struct IngestTemporal<'a> {
    /// The collection the refusal names.
    pub collection: &'a str,
    /// Whether the collection was created `WITH (bitemporal = true)`.
    pub bitemporal: bool,
    /// Where the rows come from.
    pub origin: RowOrigin,
}

impl IngestTemporal<'_> {
    /// The valid bounds of one row whose cells are `cells`, or the refusal.
    ///
    /// A cell of an ordinary column is skipped. A column named twice keeps
    /// its first value, as the row readers do. A name matches a reserved
    /// column exactly, as the stored schema spells it.
    pub fn row_bounds<'c>(
        &self,
        cells: impl IntoIterator<Item = (&'c str, TemporalCell)>,
    ) -> Result<RowBounds, ValidTimeWriteError> {
        let mut bounds = RowBounds::default();
        for (name, cell) in cells {
            let (slot, column) = if name == TS_SYSTEM {
                match (self.origin, cell) {
                    (RowOrigin::Write, _) => {
                        return Err(ValidTimeWriteError::SystemColumn {
                            collection: self.collection.to_string(),
                        });
                    }
                    (RowOrigin::Stored, TemporalCell::Ms(_)) => continue,
                    (RowOrigin::Stored, TemporalCell::NotATime(found)) => {
                        return Err(self.not_a_time(TS_SYSTEM, found));
                    }
                }
            } else if name == TS_VALID_FROM {
                (&mut bounds.from_ms, TS_VALID_FROM)
            } else if name == TS_VALID_UNTIL {
                (&mut bounds.until_ms, TS_VALID_UNTIL)
            } else {
                continue;
            };
            if !self.bitemporal {
                return Err(ValidTimeWriteError::NotBitemporal {
                    collection: self.collection.to_string(),
                    column: column.to_string(),
                });
            }
            match cell {
                TemporalCell::Ms(ms) => {
                    if slot.is_none() {
                        *slot = Some(ms);
                    }
                }
                TemporalCell::NotATime(found) => {
                    return Err(self.not_a_time(column, found));
                }
            }
        }
        if self.origin == RowOrigin::Write {
            row_interval(self.collection, bounds.from_ms, bounds.until_ms)?;
        }
        Ok(bounds)
    }

    /// The refusal of a `column` cell that holds a `found` value, not a time.
    fn not_a_time(&self, column: &str, found: &str) -> ValidTimeWriteError {
        ValidTimeWriteError::NotATime {
            collection: self.collection.to_string(),
            column: column.to_string(),
            found: found.to_string(),
        }
    }

    /// The valid bounds of one ILP line, or the refusal. A tag is text, so
    /// a tag that names a reserved column is never a time.
    pub fn line_bounds(&self, line: &IlpLine<'_>) -> Result<RowBounds, ValidTimeWriteError> {
        let tags = line
            .tags
            .iter()
            .map(|(key, _)| (key.as_ref(), TemporalCell::NotATime("a tag")));
        let fields = line
            .fields
            .iter()
            .map(|(key, value)| (key.as_ref(), field_time(value)));
        self.row_bounds(tags.chain(fields))
    }
}

/// Refuse a merged columnar row of `collection` whose bounds leave its
/// interval empty.
///
/// An `ON CONFLICT DO UPDATE` that sets one bound keeps the prior row's
/// other bound, so only the merged row shows whether the pair is ordered.
pub(crate) fn check_merged_interval(
    collection: &str,
    schema: &ColumnarSchema,
    values: &[Value],
) -> Result<(), ValidTimeWriteError> {
    // A bitemporal schema stores both bounds as Int64 cells.
    let bound = |idx: Option<usize>| {
        if let Some(Value::Integer(ms)) = idx.and_then(|idx| values.get(idx)) {
            Some(*ms)
        } else {
            None
        }
    };
    match (
        bound(schema.ts_valid_from_idx()),
        bound(schema.ts_valid_until_idx()),
    ) {
        (Some(from_ms), Some(until_ms)) => {
            row_interval(collection, Some(from_ms), Some(until_ms)).map(|_| ())
        }
        (None, _) | (Some(_), None) => Ok(()),
    }
}

/// What a native row cell holds as a temporal value. An integer is
/// milliseconds. A typed instant converts to its millisecond.
pub(crate) fn value_time(value: &Value) -> TemporalCell {
    match value {
        Value::Integer(ms) => TemporalCell::Ms(*ms),
        Value::DateTime(at) | Value::NaiveDateTime(at) => TemporalCell::Ms(at.unix_millis()),
        // `Value` is `#[non_exhaustive]`, so every other kind, present or
        // added later, is refused by name.
        other => TemporalCell::NotATime(other.type_name()),
    }
}

/// What an ILP field holds as a temporal value. An integer field (`…i`) is
/// milliseconds, and so is an unsigned field (`…u`) in the `i64` range.
pub(crate) fn field_time(value: &FieldValue<'_>) -> TemporalCell {
    match value {
        FieldValue::Int(ms) => TemporalCell::Ms(*ms),
        FieldValue::UInt(ms) => match i64::try_from(*ms) {
            Ok(ms) => TemporalCell::Ms(ms),
            Err(_) => TemporalCell::NotATime("an unsigned integer past i64::MAX"),
        },
        FieldValue::Float(_) | FieldValue::Bool(_) | FieldValue::Str(_) => {
            TemporalCell::NotATime(field_kind(value))
        }
    }
}

#[cfg(test)]
mod tests {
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
}
