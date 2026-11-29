// SPDX-License-Identifier: BUSL-1.1

//! Row identity for a columnar collection whose DDL declares a composite key.
//!
//! A composite key names a row by every key column. The row's surrogate is
//! content-addressed by one identity string built from all key parts, so two
//! rows that share one key column still get distinct surrogates.
//!
//! A collection with one key column, or with none, keeps the single-column
//! identity in `identity.rs`.

use nodedb_sql::types::SqlValue;
use nodedb_types::CollectionKey;

use super::super::super::convert::ConvertContext;
use super::super::super::value::sql_value_to_string;
use super::identity::declared_key_columns_of;

/// The key-column values a row names, rendered as the single-column identity
/// renders one value.
pub(in super::super) enum KeyParts {
    /// One rendered value per key column, in key order.
    Present(Vec<String>),
    /// The named key column is NULL or omitted.
    Missing(String),
}

/// The composite key columns of the collection `key`, in schema order.
///
/// Empty for a collection that declares fewer than two key columns, or that
/// the catalog does not hold. Only a plain columnar or spatial collection
/// declares a composite key.
pub(in super::super) fn composite_key_columns(
    ctx: &ConvertContext,
    key: CollectionKey<'_>,
) -> crate::Result<Vec<String>> {
    let columns = declared_key_columns_of(ctx, key)?;
    Ok(if columns.len() > 1 {
        columns
    } else {
        Vec::new()
    })
}

/// The declared key columns a columnar insert's schema keys on: the
/// composite key when there is one, else the single declared key, else none.
pub(in super::super) fn schema_key_columns(
    single: Option<&str>,
    composite_key: &[String],
) -> Vec<String> {
    if composite_key.is_empty() {
        single.map(str::to_string).into_iter().collect()
    } else {
        composite_key.to_vec()
    }
}

/// The values `row` names for `columns`.
pub(in super::super) fn key_parts(row: &[(String, SqlValue)], columns: &[String]) -> KeyParts {
    let mut parts = Vec::with_capacity(columns.len());
    for column in columns {
        match row.iter().find(|(name, _)| name == column) {
            Some((_, SqlValue::Null)) | None => return KeyParts::Missing(column.clone()),
            Some((_, value)) => parts.push(sql_value_to_string(value)),
        }
    }
    KeyParts::Present(parts)
}

/// The identity string of a composite key.
///
/// Each part is prefixed with its byte length and a `:`, so two distinct
/// key tuples never render the same string.
pub(super) fn composite_identity(parts: &[String]) -> String {
    let mut out = String::new();
    for part in parts {
        out.push_str(&part.len().to_string());
        out.push(':');
        out.push_str(part);
    }
    out
}

/// The identity string of a composite key whose part for each column of
/// `columns` is `part`. `None` when `part` yields none for a column.
pub(crate) fn composite_identity_of(
    columns: &[String],
    mut part: impl FnMut(&str) -> Option<String>,
) -> Option<String> {
    let parts = columns
        .iter()
        .map(|column| part(column))
        .collect::<Option<Vec<String>>>()?;
    Some(composite_identity(&parts))
}

/// The identity strings of the rows of `rows` that name every key column,
/// in row order.
pub(in super::super) fn composite_identity_keys(
    columns: &[String],
    rows: &[impl AsRef<[(String, SqlValue)]>],
) -> Vec<String> {
    rows.iter()
        .filter_map(|row| match key_parts(row.as_ref(), columns) {
            KeyParts::Present(parts) => Some(composite_identity(&parts)),
            KeyParts::Missing(_) => None,
        })
        .collect()
}

/// The refusal for a row that leaves key column `column` NULL or omitted.
/// A declared `PRIMARY KEY` implies `NOT NULL`.
pub(in super::super) fn missing_key_error(collection: &str, column: &str) -> crate::Error {
    crate::Error::RejectedConstraint {
        collection: collection.to_string(),
        constraint: "not_null".to_string(),
        detail: format!("primary key '{column}' cannot be NULL or omitted"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(pairs: &[(&str, SqlValue)]) -> Vec<(String, SqlValue)> {
        pairs
            .iter()
            .map(|(name, value)| (name.to_string(), value.clone()))
            .collect()
    }

    fn columns() -> Vec<String> {
        vec!["region".to_string(), "id".to_string()]
    }

    #[test]
    fn rows_sharing_one_key_column_get_distinct_identities() {
        let rows = vec![
            row(&[
                ("region", SqlValue::String("eu".into())),
                ("id", SqlValue::Int(1)),
            ]),
            row(&[
                ("region", SqlValue::String("eu".into())),
                ("id", SqlValue::Int(2)),
            ]),
        ];
        let keys = composite_identity_keys(&columns(), &rows);
        assert_eq!(keys.len(), 2);
        assert_ne!(keys[0], keys[1]);
    }

    #[test]
    fn the_identity_keeps_part_boundaries() {
        let a = composite_identity(&["ab".into(), "c".into()]);
        let b = composite_identity(&["a".into(), "bc".into()]);
        assert_ne!(a, b);
    }

    #[test]
    fn a_null_or_omitted_key_column_is_missing() {
        let null = row(&[("region", SqlValue::Null), ("id", SqlValue::Int(1))]);
        assert!(matches!(key_parts(&null, &columns()), KeyParts::Missing(c) if c == "region"));
        let omitted = row(&[("region", SqlValue::String("eu".into()))]);
        assert!(matches!(key_parts(&omitted, &columns()), KeyParts::Missing(c) if c == "id"));
    }
}
