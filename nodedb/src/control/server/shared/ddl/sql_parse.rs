// SPDX-License-Identifier: BUSL-1.1

//! SQL parsing helpers shared across DDL handlers.

use nodedb_sql::parser::preprocess::lex::{
    find_ascii_case_insensitive, find_ascii_case_insensitive_from,
};

use super::result::DdlError;

pub(crate) use super::sql_split::{split_value_tuples, split_values};

/// Parse one `VALUES` cell to a typed value.
///
/// The cell resolves through the planner's own `VALUES` cell rule, so typed
/// literals, casts, typed objects, fractional literals, constant/session/volatile
/// scalar expressions, and arrays all keep the exact SQL `INSERT` semantics.
/// Bare identifiers and unknown functions are refused instead of falling back
/// to literal strings.
#[cfg(test)]
pub(crate) fn parse_sql_value(
    val: &str,
    crs: &nodedb_crs::CrsContext<'_>,
) -> Result<nodedb_types::Value, nodedb_sql::SqlError> {
    parse_sql_value_with_session(val, crs, &nodedb_sql::SessionEvalContext::default())
}

/// Parse one `VALUES` cell to a typed value, resolving session scalar
/// functions against `session`.
pub(crate) fn parse_sql_value_with_session(
    val: &str,
    crs: &nodedb_crs::CrsContext<'_>,
    session: &nodedb_sql::SessionEvalContext,
) -> Result<nodedb_types::Value, nodedb_sql::SqlError> {
    parse_constant_sql_value_with_session(val, crs, session)
}

/// Parse a single SQL argument as a constant value with no raw-identifier
/// fallback. Refuses column references, subqueries, unknown functions, and
/// trailing tokens.
pub(crate) fn parse_constant_sql_value_with_session(
    val: &str,
    crs: &nodedb_crs::CrsContext<'_>,
    session: &nodedb_sql::SessionEvalContext,
) -> Result<nodedb_types::Value, nodedb_sql::SqlError> {
    let trimmed = val.trim();
    if trimmed.is_empty() {
        return Err(nodedb_sql::SqlError::Parse {
            detail: "empty constant expression".to_string(),
        });
    }
    let (value, _) =
        nodedb_sql::planner::dml_helpers::parse_values_cell_with_session(trimmed, crs, session)?;
    Ok(sql_value_to_ndb_value(value))
}

fn sql_value_to_ndb_value(v: nodedb_sql::types::SqlValue) -> nodedb_types::Value {
    use nodedb_sql::types::SqlValue;
    match v {
        SqlValue::Null => nodedb_types::Value::Null,
        SqlValue::Bool(b) => nodedb_types::Value::Bool(b),
        SqlValue::Int(i) => nodedb_types::Value::Integer(i),
        SqlValue::Float(f) => nodedb_types::Value::Float(f),
        SqlValue::Decimal(d) => nodedb_types::Value::Decimal(d),
        SqlValue::String(s) => nodedb_types::Value::String(s),
        SqlValue::Bytes(b) => nodedb_types::Value::Bytes(b),
        SqlValue::Uuid(u) => nodedb_types::Value::Uuid(u),
        SqlValue::Object(fields) => nodedb_types::Value::Object(
            fields
                .into_iter()
                .map(|(key, value)| (key, sql_value_to_ndb_value(value)))
                .collect(),
        ),
        SqlValue::Array(a) => {
            nodedb_types::Value::Array(a.into_iter().map(sql_value_to_ndb_value).collect())
        }
        SqlValue::Timestamp(dt) => nodedb_types::Value::NaiveDateTime(dt),
        SqlValue::Timestamptz(dt) => nodedb_types::Value::DateTime(dt),
        SqlValue::Geometry(g) => nodedb_types::Value::Geometry(g),
        SqlValue::Duration(d) => nodedb_types::Value::Duration(d),
    }
}

/// Extract a clause value delimited by known keywords.
///
/// Given `upper = "TYPE INT DEFAULT 0 ASSERT $value > 0"`, `original` (same
/// text in original case), and `keyword = "TYPE"`, returns `Some("int")`.
/// The value spans from after the keyword to the next keyword or end of string.
///
/// `all_keywords` lists every keyword that can terminate the value.
pub(crate) fn extract_clause(
    _upper: &str,
    original: &str,
    keyword: &str,
    all_keywords: &[&str],
) -> Option<String> {
    let kw_with_space = format!("{keyword} ");
    let start = find_ascii_case_insensitive(original, &kw_with_space)?;
    let value_start = start + kw_with_space.len();

    let end = all_keywords
        .iter()
        .filter(|&&k| !k.eq_ignore_ascii_case(keyword))
        .filter_map(|k| {
            let needle = format!("{k} ");
            find_ascii_case_insensitive_from(original, &needle, value_start)
        })
        .min()
        .unwrap_or(original.len());

    let value = original.get(value_start..end)?.trim().to_string();
    if value.is_empty() { None } else { Some(value) }
}

/// Extract the raw collection token after a SQL keyword marker.
///
/// Given `sql = "SHOW CHANGES FOR users SINCE ..."` and `marker = " FOR "`,
/// returns `Some("users")`. Returns `None` when the marker is missing or no
/// token follows it.
///
/// The token keeps its quoting. Each caller decodes it through
/// [`parse_ident_token`], or through `nodedb_sql::reserved::check_identifier`
/// when it reports a different error type.
pub(crate) fn extract_collection_token_after<'a>(sql: &'a str, marker: &str) -> Option<&'a str> {
    let pos = find_ascii_case_insensitive(sql, marker)?;
    sql.get(pos + marker.len()..)?.split_whitespace().next()
}

/// Parse a timestamp from a SINCE clause.
///
/// Accepts ISO 8601 datetime strings or raw milliseconds.
/// Returns an error with a descriptive message for invalid formats.
pub(crate) fn parse_since_timestamp(input: &str) -> crate::Result<u64> {
    // Try ISO 8601 first.
    if let Some(dt) = nodedb_types::NdbDateTime::parse(input) {
        return Ok(dt.unix_millis() as u64);
    }
    // Fall back to raw u64 milliseconds.
    input.parse::<u64>().map_err(|_| crate::Error::BadRequest {
        detail: format!(
            "invalid SINCE format: '{input}'. Expected ISO 8601 datetime or milliseconds"
        ),
    })
}

/// Resolve a raw statement token to the stored identifier it names.
///
/// Handlers that read a name straight out of a whitespace-split statement get
/// the token with its double quotes still attached. `check_identifier` decodes
/// it the way the DDL parser front end does: a quoted token keeps its case, a
/// bare token lowercases, and a malformed or reserved token is rejected.
///
/// The same function guards `CREATE COLLECTION`, so a name it rejects here can
/// name no stored object.
pub fn parse_ident_token(token: &str) -> Result<String, DdlError> {
    nodedb_sql::reserved::check_identifier(token)
        .map_err(|error| DdlError::new("42602", error.to_string()))
}

/// Resolve a raw statement token to the name it spells, with no reserved
/// word or grammar check.
///
/// A double-quoted token keeps its case, with `""` read as one quote. A bare
/// token lowercases. This is the rule the DDL parser applies to a name its
/// statement reads without the reserved-word check, such as a schedule or
/// alert name. A name that must pass that check goes through
/// [`parse_ident_token`].
pub fn resolve_name_token(token: &str) -> String {
    match token
        .strip_prefix('"')
        .and_then(|quoted| quoted.strip_suffix('"'))
    {
        Some(quoted) if !quoted.is_empty() => quoted.replace("\"\"", "\""),
        _ => token.to_lowercase(),
    }
}

/// Resolve a raw token that names an identifier or the `*` wildcard.
///
/// A clause meaning "every column" or "every collection" carries `*` where an
/// identifier otherwise sits. Only the clauses whose grammar accepts the
/// wildcard call this; every other slot stays on [`parse_ident_token`].
pub fn parse_ident_or_wildcard_token(token: &str) -> Result<String, DdlError> {
    nodedb_sql::reserved::check_identifier_or_wildcard(token)
        .map_err(|error| DdlError::new("42602", error.to_string()))
}

/// Resolve a raw token that names a relation, which can be a system catalog
/// relation such as `_system.audit_log` or `pg_catalog.pg_class`.
///
/// Only a statement whose target can be a catalog relation calls this. A
/// statement that addresses user collections alone stays on
/// [`parse_ident_token`], so a qualified name there is still rejected.
pub fn parse_relation_token(token: &str) -> Result<String, DdlError> {
    nodedb_sql::parser::normalize::check_relation_token(token)
        .map_err(|error| DdlError::new("42602", error.to_string()))
}

/// Resolve a raw stream token, keeping the `topic:` buffer-key prefix.
///
/// A consumer group names either a change stream or a topic. The `topic:`
/// prefix is a storage key, not part of the identifier, so it passes through
/// while the name after it goes through [`parse_ident_token`].
pub fn parse_stream_ident_token(token: &str) -> Result<String, DdlError> {
    match token.strip_prefix("topic:") {
        Some(topic) => Ok(format!("topic:{}", parse_ident_token(topic)?)),
        None => parse_ident_token(token),
    }
}

/// Decode a hex string into bytes.
///
/// Returns `None` if the input has an odd number of characters or contains
/// characters that are not valid hexadecimal digits.
pub fn hex_decode(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    let mut bytes = Vec::with_capacity(s.len() / 2);
    for i in (0..s.len()).step_by(2) {
        let byte = u8::from_str_radix(s.get(i..i + 2)?, 16).ok()?;
        bytes.push(byte);
    }
    Some(bytes)
}

#[cfg(test)]
#[path = "sql_parse_tests.rs"]
mod tests;
