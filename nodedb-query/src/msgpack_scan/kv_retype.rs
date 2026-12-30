// SPDX-License-Identifier: Apache-2.0

//! Stored KV values read as their declared types.
//!
//! A KV body can hold an instant or a UUID as text, and a duration as text or
//! as its microseconds. Two forms of one column do not order, group or join
//! together, so a row presents each value in the type its column declares.

use nodedb_types::columnar::{ColumnDef, ColumnType};
use nodedb_types::{NdbDateTime, NdbDuration, Value};

use crate::msgpack_scan::{KvBodyError, extract_field, read_value};

/// The value `stored` is under a column of `column_type`. `None` when it
/// already has that type, or spells no value of it.
fn retyped(column_type: &ColumnType, stored: &Value) -> Option<Value> {
    match (column_type, stored) {
        (ColumnType::Timestamp, Value::String(text)) => {
            NdbDateTime::parse(text).map(Value::NaiveDateTime)
        }
        (ColumnType::Timestamptz, Value::String(text)) => {
            NdbDateTime::parse(text).map(Value::DateTime)
        }
        (ColumnType::Uuid, Value::String(text)) => {
            nodedb_types::id_gen::canonical_uuid(text).map(Value::Uuid)
        }
        (ColumnType::Duration, Value::String(text)) => {
            NdbDuration::parse(text).map(Value::Duration)
        }
        (ColumnType::Duration, Value::Integer(micros)) => {
            Some(Value::Duration(NdbDuration::from_micros(*micros)))
        }
        _ => None,
    }
}

/// Whether a column of `column_type` can be stored in another form.
pub fn has_older_form(column_type: &ColumnType) -> bool {
    matches!(
        column_type,
        ColumnType::Timestamp | ColumnType::Timestamptz | ColumnType::Uuid | ColumnType::Duration
    )
}

/// Re-type the fields of a decoded row in place.
pub(super) fn retype_fields(
    fields: &mut std::collections::HashMap<String, Value>,
    columns: &[ColumnDef],
) {
    for column in columns.iter().filter(|c| has_older_form(&c.column_type)) {
        if let Some(slot) = fields.get_mut(&column.name)
            && let Some(value) = retyped(&column.column_type, slot)
        {
            *slot = value;
        }
    }
}

/// `row`, a msgpack map, with every column in its declared type. The bytes
/// are kept when no column needs it, which is each row this version wrote.
pub(super) fn retype_row(row: Vec<u8>, columns: &[ColumnDef]) -> Result<Vec<u8>, KvBodyError> {
    let needed = columns
        .iter()
        .filter(|c| has_older_form(&c.column_type))
        .any(|column| {
            extract_field(&row, 0, &column.name)
                .and_then(|(start, _)| read_value(&row, start))
                .is_some_and(|stored| retyped(&column.column_type, &stored).is_some())
        });
    if !needed {
        return Ok(row);
    }
    match nodedb_types::value_from_msgpack(&row)? {
        Value::Object(mut fields) => {
            retype_fields(&mut fields, columns);
            zerompk::to_msgpack_vec(&Value::Object(fields)).map_err(KvBodyError::Encode)
        }
        _ => Ok(row),
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::columnar::{ColumnDef, ColumnType};

    use super::*;
    use crate::msgpack_scan::{KvRowShape, kv_body_to_row, kv_row_msgpack_with_shape};

    fn columns() -> Vec<ColumnDef> {
        vec![
            ColumnDef::nullable("x", ColumnType::Timestamp),
            ColumnDef::nullable("u", ColumnType::Uuid),
            ColumnDef::nullable("v", ColumnType::Duration),
            ColumnDef::nullable("s", ColumnType::String),
        ]
    }

    fn body(fields: &[(&str, Value)]) -> Vec<u8> {
        let map = fields
            .iter()
            .map(|(name, value)| ((*name).to_owned(), value.clone()))
            .collect();
        nodedb_types::value_to_msgpack(&Value::Object(map)).expect("body")
    }

    fn row(stored: &[u8], columns: &[ColumnDef]) -> std::collections::HashMap<String, Value> {
        let shape = KvRowShape {
            columns,
            ..KvRowShape::default()
        };
        let row = kv_row_msgpack_with_shape("k", stored, shape).expect("row");
        match kv_body_to_row(&row).expect("decode").0 {
            Value::Object(fields) => fields,
            other => panic!("expected an object, got {other:?}"),
        }
    }

    #[test]
    fn older_forms_read_as_the_declared_type() {
        let stored = body(&[
            ("x", Value::String("2024-03-01T00:00:00Z".into())),
            (
                "u",
                Value::String("550E8400-E29B-41D4-A716-446655440003".into()),
            ),
            ("v", Value::Integer(3_600_000_000)),
            ("s", Value::String("2024-03-01".into())),
        ]);
        let fields = row(&stored, &columns());
        let at = NdbDateTime::parse("2024-03-01").expect("instant");
        assert_eq!(fields["x"], Value::NaiveDateTime(at));
        assert_eq!(
            fields["u"],
            Value::Uuid("550e8400-e29b-41d4-a716-446655440003".into())
        );
        assert_eq!(
            fields["v"],
            Value::Duration(NdbDuration::from_micros(3_600_000_000))
        );
        assert_eq!(fields["s"], Value::String("2024-03-01".into()));
    }

    #[test]
    fn text_that_spells_no_value_stays() {
        let stored = body(&[("x", Value::String("soon".into()))]);
        assert_eq!(row(&stored, &columns())["x"], Value::String("soon".into()));
    }

    #[test]
    fn a_raw_body_reads_as_its_one_declared_column() {
        let columns = [ColumnDef::nullable("x", ColumnType::Timestamp)];
        let shape = KvRowShape {
            single_value_col: Some("x"),
            columns: &columns,
            ..KvRowShape::default()
        };
        let row = kv_row_msgpack_with_shape("k", b"2024-03-01", shape).expect("row");
        let Value::Object(fields) = kv_body_to_row(&row).expect("decode").0 else {
            panic!("expected an object");
        };
        assert!(matches!(fields["x"], Value::NaiveDateTime(_)));
    }
}
