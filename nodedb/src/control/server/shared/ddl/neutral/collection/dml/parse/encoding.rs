// SPDX-License-Identifier: BUSL-1.1

use nodedb_sql::SqlError;
use nodedb_sql::parser::preprocess::value_to_sql_literal;

/// Quote a user-supplied map key for safe inclusion as a SQL column
/// identifier. Object-literal keys come from untrusted client payloads;
/// concatenating them raw into generated SQL allows a crafted key to
/// close the column list and inject arbitrary statements. Double-quoted
/// identifiers are the SQL standard form; embedded double quotes are
/// escaped by doubling.
fn quote_column_identifier(key: &str) -> String {
    ::nodedb_types::quote_ident(key)
}

/// Build a SQL INSERT statement from field map.
///
/// Produces `INSERT INTO coll ("col1", "col2") VALUES ('val1', 'val2')`.
/// Column identifiers are double-quoted so that map keys containing
/// punctuation, whitespace, or SQL syntax are treated as a single
/// identifier by the downstream parser instead of fragmenting the
/// statement.
pub(in crate::control::server::shared::ddl::neutral::collection) fn fields_to_insert_sql(
    collection: &str,
    fields: &std::collections::HashMap<String, nodedb_types::Value>,
) -> Result<String, SqlError> {
    fields_to_write_sql("INSERT INTO", collection, std::slice::from_ref(fields))
}

/// Build the SQL INSERT statements for the field maps of `rows`, in row order.
/// See `fields_to_insert_sql` for the identifier quoting rationale and
/// `write_statements` for the grouping rule.
pub(in crate::control::server::shared::ddl::neutral::collection) fn rows_to_insert_sqls(
    collection: &str,
    rows: &[std::collections::HashMap<String, nodedb_types::Value>],
) -> Result<Vec<String>, SqlError> {
    write_statements("INSERT INTO", collection, rows)
}

/// Build the SQL UPSERT statements for the field maps of `rows`, in row order.
/// See `fields_to_insert_sql` for the identifier quoting rationale and
/// `write_statements` for the grouping rule.
pub(in crate::control::server::shared::ddl::neutral::collection) fn fields_to_upsert_sqls(
    collection: &str,
    rows: &[std::collections::HashMap<String, nodedb_types::Value>],
) -> Result<Vec<String>, SqlError> {
    write_statements("UPSERT INTO", collection, rows)
}

/// One statement per run of consecutive rows that name the same keys. A key a
/// row does not name stays out of its statement, so a declared DEFAULT fills it
/// on insert and an upsert leaves the stored field alone. A statement never
/// writes `NULL` for a key its row did not supply.
fn write_statements(
    keyword: &str,
    collection: &str,
    rows: &[std::collections::HashMap<String, nodedb_types::Value>],
) -> Result<Vec<String>, SqlError> {
    let mut statements = Vec::new();
    let mut start = 0;
    for end in 1..=rows.len() {
        let run_ends = end == rows.len()
            || rows[end].len() != rows[start].len()
            || rows[end].keys().any(|k| !rows[start].contains_key(k));
        if run_ends {
            statements.push(fields_to_write_sql(keyword, collection, &rows[start..end])?);
            start = end;
        }
    }
    Ok(statements)
}

/// The column list is the sorted union of every row's keys. The caller passes
/// rows that name the same keys, so no cell is filled. A value with no SQL
/// literal is an error.
fn fields_to_write_sql(
    keyword: &str,
    collection: &str,
    rows: &[std::collections::HashMap<String, nodedb_types::Value>],
) -> Result<String, SqlError> {
    let columns: std::collections::BTreeSet<&str> = rows
        .iter()
        .flat_map(|row| row.keys().map(String::as_str))
        .collect();
    let cols: Vec<String> = columns
        .iter()
        .map(|key| quote_column_identifier(key))
        .collect();
    let tuples = rows
        .iter()
        .map(|row| -> Result<String, SqlError> {
            let vals = columns
                .iter()
                .map(|key| match row.get(*key) {
                    Some(value) => value_to_sql_literal(value),
                    None => Ok("NULL".to_owned()),
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok(format!("({})", vals.join(", ")))
        })
        .collect::<Result<Vec<_>, SqlError>>()?;

    Ok(format!(
        "{keyword} {} ({}) VALUES {}",
        ::nodedb_types::quote_ident(collection),
        cols.join(", "),
        tuples.join(", ")
    ))
}

#[cfg(test)]
#[path = "encoding_tests.rs"]
mod tests;
