// SPDX-License-Identifier: BUSL-1.1

//! Startup upgrade of secondary-index entries of an older format.

use nodedb_physical::physical_plan::StorageMode;
use nodedb_types::columnar::{ColumnType, StrictSchema};
use nodedb_types::{NdbDateTime, NdbDuration, TenantId, Value};

use crate::data::executor::core_loop::CoreLoop;
use crate::engine::document::store::extract::normalize_path;

impl CoreLoop {
    /// Upgrade the `INDEXES_VERSIONED` entries of an older format on startup,
    /// in place, preserving every entry's
    /// exact `(doc_id, sys_from)` and `TAG_LIVE`/`TAG_TOMBSTONE` byte.
    ///
    /// An older entry gives only the text of its value. The type comes from the
    /// stored row, then from the strict column declaration. An entry with
    /// neither stays text.
    pub(in crate::data) fn migrate_secondary_index_format(&mut self) -> crate::Result<()> {
        let configs = &self.doc_configs;
        let sparse = &self.sparse;
        self.sparse.migrate_indexes_in_place(|entry| {
            let key = (
                crate::types::DatabaseId::new(entry.database_id),
                TenantId::new(entry.tenant),
                entry.coll.to_string(),
            );
            let strict_schema = configs.get(&key).and_then(|c| match &c.storage_mode {
                StorageMode::Strict { schema } => Some(schema),
                StorageMode::Schemaless => None,
            });
            let stored = sparse
                .get(entry.database_id, entry.tenant, entry.coll, &entry.doc_id)
                .ok()
                .flatten()
                .and_then(|body| {
                    crate::data::executor::doc_format::decode_typed_document_or_binary_tuple(
                        &body,
                        strict_schema,
                        "index migration type check",
                    )
                    .ok()
                });
            legacy_value(entry.field, entry.value, stored.as_ref(), strict_schema)
        })
    }
}

/// The typed value the older index text `text` of `field` stands for.
fn legacy_value(
    field: &str,
    text: &str,
    stored: Option<&Value>,
    strict_schema: Option<&StrictSchema>,
) -> Value {
    let path = normalize_path(field);
    let mut current = stored;
    for segment in path.split('.') {
        current = match current {
            Some(Value::Object(fields)) => fields.get(segment),
            _ => None,
        };
    }
    // An array index files each element of the row.
    let samples = match current {
        Some(Value::Array(items)) => items.as_slice(),
        Some(scalar) => std::slice::from_ref(scalar),
        None => &[],
    };
    let mut typed = samples.iter().filter_map(|sample| parse_as(text, sample));
    let first = typed.next();
    // The element that still holds the value names its type.
    if let Some(held) = first
        .iter()
        .cloned()
        .chain(typed)
        .find(|value| samples.contains(value))
    {
        return held;
    }
    let declared = strict_schema
        .and_then(|schema| schema.columns.iter().find(|c| c.name == path))
        .and_then(|column| match column.column_type {
            ColumnType::Bool => parse_as(text, &Value::Bool(false)),
            ColumnType::Int64 => parse_as(text, &Value::Integer(0)),
            ColumnType::Float64 => parse_as(text, &Value::Float(0.0)),
            ColumnType::Decimal(_) => parse_as(text, &Value::Decimal(Default::default())),
            ColumnType::Timestamp => NdbDateTime::parse(text).map(Value::NaiveDateTime),
            ColumnType::Timestamptz => NdbDateTime::parse(text).map(Value::DateTime),
            ColumnType::Duration => NdbDuration::parse(text).map(Value::Duration),
            _ => None,
        });
    declared
        .or(first)
        .unwrap_or_else(|| Value::String(text.to_string()))
}

/// `text` read as the type of `sample`, or `None` when it does not parse.
fn parse_as(text: &str, sample: &Value) -> Option<Value> {
    match sample {
        Value::Bool(_) => text.parse().ok().map(Value::Bool),
        Value::Integer(_) => text.parse().ok().map(Value::Integer),
        Value::Float(_) => text.parse().ok().map(Value::Float),
        Value::Decimal(_) => text.parse().ok().map(Value::Decimal),
        Value::NaiveDateTime(_) => NdbDateTime::parse(text).map(Value::NaiveDateTime),
        Value::DateTime(_) => NdbDateTime::parse(text).map(Value::DateTime),
        Value::Duration(_) => NdbDuration::parse(text).map(Value::Duration),
        _ => Some(Value::String(text.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(fields: &[(&str, Value)]) -> Value {
        Value::Object(
            fields
                .iter()
                .map(|(name, value)| (name.to_string(), value.clone()))
                .collect(),
        )
    }

    #[test]
    fn a_legacy_text_takes_the_type_its_row_holds() {
        let decimal = Value::Decimal("1.50".parse().expect("decimal"));
        let stored = row(&[
            ("d", decimal.clone()),
            ("n", Value::Integer(7)),
            ("s", Value::String("7".into())),
            (
                "tags",
                Value::Array(vec![Value::Integer(1), Value::String("2".into())]),
            ),
        ]);
        for (field, text, want) in [
            ("$.d", "1.50", decimal.clone()),
            ("$.d", "1.5", decimal),
            ("$.n", "7", Value::Integer(7)),
            ("$.s", "7", Value::String("7".into())),
            ("$.tags", "1", Value::Integer(1)),
            ("$.tags", "2", Value::String("2".into())),
        ] {
            assert_eq!(
                legacy_value(field, text, Some(&stored), None),
                want,
                "{field} {text}"
            );
        }
        // An older version of the row held another value of the same type.
        assert_eq!(
            legacy_value("$.n", "8", Some(&stored), None),
            Value::Integer(8)
        );
        assert_eq!(
            legacy_value("$.gone", "8", Some(&stored), None),
            Value::String("8".into())
        );
    }
}
