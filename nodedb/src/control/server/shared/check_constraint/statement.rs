// SPDX-License-Identifier: BUSL-1.1

//! Statement-level enum-label enforcement for the SQL write path, shared by
//! every protocol.
//!
//! Runs on an INSERT or UPDATE statement before planning: the collection and
//! the column/value pairs come from the SQL text.

use std::collections::HashMap;

use nodedb_sql::parser::preprocess::lex::keyword_position_outside_literals;
use nodedb_types::{DatabaseId, strip_prefix_ascii_case_insensitive};

use super::with_ast::{
    extract_with_collection, extract_with_insert_rows, extract_with_update_fields,
};

use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::identity::{AuthenticatedIdentity, Permission};
use crate::control::server::shared::authorization::authorize_collection;
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::server::shared::ddl::sql_split::{leading_value_tuples, split_values};
use crate::control::state::SharedState;

/// Validate the enum-typed column values of the INSERT or UPDATE in `sql`
/// against the custom type registry. Any other statement, and a collection
/// with no enum-typed column, passes.
pub fn enforce_statement_enum_labels(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<(), DdlError> {
    let Some((coll_name, is_insert)) = extract_collection_from_sql(sql) else {
        return Ok(());
    };
    let tenant_id = identity.tenant_id;

    // Authorize the target before the catalog lookup, so unauthorized SQL
    // cannot probe collection metadata.
    let audit = ArcAuditEmitter(std::sync::Arc::clone(&state.audit));
    authorize_collection(
        identity,
        database_id,
        &coll_name,
        Permission::Write,
        &state.permissions,
        &state.roles,
        &audit,
    )
    .map_err(|error| DdlError::new("42501", error.resource().to_owned()))?;

    let catalog = state.credentials.catalog();
    let Some(coll) = catalog
        .get_collection(database_id, tenant_id.as_u64(), &coll_name)
        .map_err(|e| DdlError::from_error_in_context("read collection metadata", &e))?
    else {
        return Ok(());
    };
    // Quick path: a collection with no enum-typed column has no label to
    // validate, so the statement text is never parsed.
    let enum_columns: Vec<&(String, String)> = coll
        .fields
        .iter()
        .filter(|(_, type_name)| {
            state
                .custom_type_registry
                .get(database_id.as_u64(), tenant_id.as_u64(), type_name)
                .is_some_and(|stored| {
                    matches!(
                        stored.def,
                        crate::control::security::catalog::custom_types::CustomTypeDef::Enum { .. }
                    )
                })
        })
        .collect();
    if enum_columns.is_empty() {
        return Ok(());
    }

    let rows = if is_insert {
        extract_insert_rows(sql)
    } else {
        extract_update_fields(sql).map(|fields| vec![fields])
    };
    // Unparseable text is the planner's to refuse.
    let Ok(rows) = rows else {
        return Ok(());
    };

    for fields in &rows {
        for (field_name, type_name) in &enum_columns {
            let Some(nodedb_types::Value::String(label)) = fields.get(field_name.as_str()) else {
                continue;
            };
            if let Err(msg) = state.custom_type_registry.validate_enum_label(
                database_id.as_u64(),
                tenant_id.as_u64(),
                type_name,
                label,
            ) {
                return Err(DdlError::new("22P02", msg));
            }
        }
    }
    Ok(())
}

/// Extract the collection name and operation type from an INSERT or UPDATE SQL
/// statement. Returns `None` for any other statement kind.
fn extract_collection_from_sql(sql: &str) -> Option<(String, bool)> {
    // `INSERT INTO ARRAY <name>` writes cells, not collection rows: no CHECK
    // constraint or enum column applies, and the plan is authorized against the
    // array name. The prefix matches the one the array statement parser takes.
    if strip_prefix_ascii_case_insensitive(sql.trim_start(), "INSERT INTO ARRAY ").is_some() {
        return None;
    }
    if let Some(after) = strip_prefix_ascii_case_insensitive(sql, "INSERT INTO ") {
        let after = after.trim_start();
        let end = after
            .find(|c: char| c.is_whitespace() || c == '(')
            .unwrap_or(after.len());
        Some((after[..end].to_lowercase(), true))
    } else if let Some(after) = strip_prefix_ascii_case_insensitive(sql, "UPDATE ") {
        let after = after.trim_start();
        let end = after
            .find(|c: char| c.is_whitespace())
            .unwrap_or(after.len());
        Some((after[..end].to_lowercase(), false))
    } else {
        extract_with_collection(sql)
    }
}

/// The first row of [`extract_insert_rows`].
#[cfg(test)]
fn extract_insert_fields(sql: &str) -> Result<HashMap<String, nodedb_types::Value>, String> {
    extract_insert_rows(sql).map(|rows| rows.into_iter().next().unwrap_or_default())
}

/// The column/value pairs of every row of
/// `INSERT INTO x (col1, col2) VALUES (val1, val2), ...`.
fn extract_insert_rows(sql: &str) -> Result<Vec<HashMap<String, nodedb_types::Value>>, String> {
    if let Some(rows) = extract_with_insert_rows(sql) {
        return Ok(rows);
    }
    let preview = || sql.chars().take(60).collect::<String>();
    // A keyword, parenthesis or comma inside a literal or comment is text.
    let values_pos = keyword_position_outside_literals(sql, "VALUES")
        .ok_or_else(|| format!("missing VALUES keyword in INSERT: {}", preview()))?;
    let head = &sql[..values_pos];
    let cols_start = head
        .find('(')
        .ok_or_else(|| format!("missing '(' in INSERT: {}", preview()))?;
    let cols_end = head
        .rfind(')')
        .filter(|end| *end > cols_start)
        .ok_or_else(|| "missing ')' after column list in INSERT".to_string())?;
    let cols = split_values(&head[cols_start + 1..cols_end])?;

    let body = sql[values_pos + "VALUES".len()..]
        .trim_end()
        .trim_end_matches(';');
    let mut rows = Vec::new();
    for tuple in leading_value_tuples(body)? {
        let values = split_values(tuple)?;
        let mut fields = HashMap::new();
        for (col, value) in cols.iter().zip(&values) {
            let name = col
                .trim()
                .trim_matches('"')
                .trim_matches('`')
                .to_lowercase();
            fields.insert(name, parse_sql_literal(value));
        }
        rows.push(fields);
    }
    Ok(rows)
}

/// Extract column/value pairs from `UPDATE x SET col1 = val1, col2 = val2 WHERE ...`.
fn extract_update_fields(sql: &str) -> Result<HashMap<String, nodedb_types::Value>, String> {
    if let Some(fields) = extract_with_update_fields(sql) {
        return Ok(fields);
    }
    let set_pos = keyword_position_outside_literals(sql, "SET")
        .ok_or_else(|| "missing SET keyword in UPDATE".to_string())?
        + "SET".len();

    let where_pos = keyword_position_outside_literals(&sql[set_pos..], "WHERE")
        .map_or(sql.len(), |at| set_pos + at);
    let assignments_str = &sql[set_pos..where_pos];

    let mut fields = HashMap::new();
    for assignment in split_top_level_commas(assignments_str) {
        let assignment = assignment.trim();
        if let Some(eq_pos) = assignment.find('=') {
            let col = assignment[..eq_pos]
                .trim()
                .trim_matches('"')
                .trim_matches('`')
                .to_lowercase();
            let val_str = assignment[eq_pos + 1..].trim();
            let val = parse_sql_literal(val_str);
            fields.insert(col, val);
        }
    }

    Ok(fields)
}

/// Split a string on commas, respecting parentheses and string quotes.
fn split_top_level_commas(s: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut depth = 0i32;
    let mut in_single_quote = false;
    let mut in_double_quote = false;
    let mut last = 0;

    for (i, ch) in s.char_indices() {
        match ch {
            '\'' if !in_double_quote => in_single_quote = !in_single_quote,
            '"' if !in_single_quote => in_double_quote = !in_double_quote,
            '(' if !in_single_quote && !in_double_quote => depth += 1,
            ')' if !in_single_quote && !in_double_quote => depth -= 1,
            ',' if depth == 0 && !in_single_quote && !in_double_quote => {
                parts.push(&s[last..i]);
                last = i + 1;
            }
            _ => {}
        }
    }
    parts.push(&s[last..]);
    parts
}

/// Parse a SQL literal string into a Value (best-effort).
pub(super) fn parse_sql_literal(s: &str) -> nodedb_types::Value {
    let s = s.trim();

    if s.eq_ignore_ascii_case("NULL") {
        return nodedb_types::Value::Null;
    }
    if s.eq_ignore_ascii_case("TRUE") {
        return nodedb_types::Value::Bool(true);
    }
    if s.eq_ignore_ascii_case("FALSE") {
        return nodedb_types::Value::Bool(false);
    }
    if let Some(inner) = s
        .strip_prefix('\'')
        .and_then(|value| value.strip_suffix('\''))
    {
        return nodedb_types::Value::String(inner.replace("''", "'"));
    }
    if let Ok(i) = s.parse::<i64>() {
        return nodedb_types::Value::Integer(i);
    }
    if let Ok(f) = s.parse::<f64>() {
        return nodedb_types::Value::Float(f);
    }
    nodedb_types::Value::String(s.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_insert_fields_basic() {
        let fields = extract_insert_fields("INSERT INTO t (a, b) VALUES ('hello', 42)").unwrap();
        assert_eq!(
            fields.get("a"),
            Some(&nodedb_types::Value::String("hello".into()))
        );
        assert_eq!(fields.get("b"), Some(&nodedb_types::Value::Integer(42)));
    }

    #[test]
    fn extract_insert_fields_error_on_bad_sql() {
        let result = extract_insert_fields("INSERT INTO t no_parens");
        assert!(result.is_err());
    }

    #[test]
    fn extract_insert_fields_with_unicode_before_values_preserves_original_offsets() {
        let fields = extract_insert_fields("INSERT INTO tﬀﬀ (a) VALUES (42)").unwrap();
        assert_eq!(fields.get("a"), Some(&nodedb_types::Value::Integer(42)));
    }

    #[test]
    fn malformed_insert_preview_respects_utf8_boundaries() {
        let sql = format!("INSERT INTO {}é no_parens", "a".repeat(47));
        assert_eq!(sql.find('é'), Some(59));
        assert!(extract_insert_fields(&sql).is_err());
    }

    #[test]
    fn extract_update_fields_basic() {
        let fields = extract_update_fields("UPDATE t SET x = 10, y = 'hi' WHERE id = '1'").unwrap();
        assert_eq!(fields.get("x"), Some(&nodedb_types::Value::Integer(10)));
        assert_eq!(
            fields.get("y"),
            Some(&nodedb_types::Value::String("hi".into()))
        );
    }

    #[test]
    fn extract_update_fields_with_unicode_before_set_preserves_original_offsets() {
        let fields = extract_update_fields("UPDATE tǰ SET x = 10 WHERE id = '1'").unwrap();
        assert_eq!(fields.get("x"), Some(&nodedb_types::Value::Integer(10)));
    }

    #[test]
    fn an_array_insert_names_no_collection() {
        for sql in [
            "INSERT INTO ARRAY grid COORDS (1) VALUES (1.0)",
            "  insert into array Grid coords (1) values (1.0)",
        ] {
            assert_eq!(extract_collection_from_sql(sql), None, "{sql}");
        }
        assert_eq!(
            extract_collection_from_sql("INSERT INTO array(id) VALUES (1)"),
            Some(("array".to_string(), true))
        );
    }

    #[test]
    fn with_cte_update_extracts_collection_and_fields() {
        let sql = "WITH s AS (SELECT id FROM t WHERE id = 'ignored') UPDATE orders SET status = 'bad', n = 6 FROM s WHERE orders.id = 'o1'";
        assert_eq!(
            extract_collection_from_sql(sql),
            Some(("orders".to_string(), false))
        );
        let fields = extract_update_fields(sql).unwrap();
        assert_eq!(
            fields.get("status"),
            Some(&nodedb_types::Value::String("bad".into()))
        );
        assert_eq!(fields.get("n"), Some(&nodedb_types::Value::Integer(6)));
    }

    #[test]
    fn insert_rows_are_read_past_quoted_structure() {
        let rows = extract_insert_rows(
            "INSERT INTO t (a, b) VALUES ('a)', 'x'), ('(', 'VALUES') ON CONFLICT DO NOTHING",
        )
        .unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(
            rows[0].get("b"),
            Some(&nodedb_types::Value::String("x".into()))
        );
        assert_eq!(
            rows[1].get("a"),
            Some(&nodedb_types::Value::String("(".into()))
        );
    }
}
