// SPDX-License-Identifier: BUSL-1.1

//! Row variable bindings for trigger execution.
//!
//! Provides NEW/OLD row references and statement-level variables (TG_OP, etc.)
//! that are substituted into SQL text before planning.
//!
//! Uses `nodedb_types::Value` internally instead of `serde_json::Value` for
//! fewer heap allocations. JSON values are converted at the API boundary.

use std::collections::HashMap;

use nodedb_types::Value;

use super::sql_bytes::skip_ascii_whitespace;

/// Row bindings available during trigger/procedure body execution.
#[derive(Debug, Clone)]
pub struct RowBindings {
    /// NEW row fields (INSERT/UPDATE). None for DELETE.
    new_row: Option<HashMap<String, Value>>,
    /// OLD row fields (UPDATE/DELETE). None for INSERT.
    old_row: Option<HashMap<String, Value>>,
    /// DML operation name: "INSERT", "UPDATE", "DELETE".
    tg_op: String,
    /// Collection name.
    tg_table_name: String,
    /// Trigger timing: "BEFORE" or "AFTER".
    tg_when: String,
    /// Additional variables (loop variables, procedure parameters).
    variables: HashMap<String, String>,
}

impl RowBindings {
    /// Create empty bindings (for stored procedure execution — no NEW/OLD).
    pub fn empty() -> Self {
        Self {
            new_row: None,
            old_row: None,
            tg_op: String::new(),
            tg_table_name: String::new(),
            tg_when: String::new(),
            variables: HashMap::new(),
        }
    }

    /// Create bindings with procedure parameter values substituted.
    pub fn with_params(params: HashMap<String, String>) -> Self {
        // Normalize in a stable source-key order so malformed case-colliding
        // input maps cannot make the selected binding depend on HashMap order.
        let mut params = params.into_iter().collect::<Vec<_>>();
        params.sort_by(|(left, _), (right, _)| left.cmp(right));
        let variables = params
            .into_iter()
            .map(|(name, value)| (name.to_lowercase(), value))
            .collect();
        Self {
            new_row: None,
            old_row: None,
            tg_op: String::new(),
            tg_table_name: String::new(),
            tg_when: String::new(),
            variables,
        }
    }

    /// Create a copy with an additional variable binding (for loop variables).
    pub fn with_variable(&self, name: &str, value: &str) -> Self {
        let mut copy = self.clone();
        copy.variables
            .insert(name.to_lowercase(), value.to_string());
        copy
    }

    /// Create a copy with multiple variable bindings merged in.
    pub fn with_variables(&self, vars: impl IntoIterator<Item = (String, String)>) -> Self {
        let mut copy = self.clone();
        for (name, value) in vars {
            copy.variables.insert(name.to_lowercase(), value);
        }
        copy
    }

    /// Create a copy with replaced NEW row fields (for BEFORE trigger chaining).
    ///
    /// Used when a BEFORE trigger modifies the NEW row and subsequent triggers
    /// in the chain need to see the updated values.
    pub fn with_new_row(&self, new_row: HashMap<String, Value>) -> Self {
        let mut copy = self.clone();
        copy.new_row = Some(new_row);
        copy
    }

    /// Create bindings for a BEFORE INSERT trigger.
    pub fn before_insert(collection: &str, new_row: HashMap<String, Value>) -> Self {
        Self {
            new_row: Some(new_row),
            old_row: None,
            tg_op: "INSERT".into(),
            tg_table_name: collection.into(),
            tg_when: "BEFORE".into(),
            variables: HashMap::new(),
        }
    }

    /// Create bindings for a BEFORE UPDATE trigger.
    pub fn before_update(
        collection: &str,
        old_row: HashMap<String, Value>,
        new_row: HashMap<String, Value>,
    ) -> Self {
        Self {
            new_row: Some(new_row),
            old_row: Some(old_row),
            tg_op: "UPDATE".into(),
            tg_table_name: collection.into(),
            tg_when: "BEFORE".into(),
            variables: HashMap::new(),
        }
    }

    /// Create bindings for a BEFORE DELETE trigger.
    pub fn before_delete(collection: &str, old_row: HashMap<String, Value>) -> Self {
        Self {
            new_row: None,
            old_row: Some(old_row),
            tg_op: "DELETE".into(),
            tg_table_name: collection.into(),
            tg_when: "BEFORE".into(),
            variables: HashMap::new(),
        }
    }

    /// Create bindings for an AFTER INSERT trigger.
    pub fn after_insert(collection: &str, new_row: HashMap<String, Value>) -> Self {
        Self {
            new_row: Some(new_row),
            old_row: None,
            tg_op: "INSERT".into(),
            tg_table_name: collection.into(),
            tg_when: "AFTER".into(),
            variables: HashMap::new(),
        }
    }

    /// Create bindings for an AFTER UPDATE trigger.
    pub fn after_update(
        collection: &str,
        old_row: HashMap<String, Value>,
        new_row: HashMap<String, Value>,
    ) -> Self {
        Self {
            new_row: Some(new_row),
            old_row: Some(old_row),
            tg_op: "UPDATE".into(),
            tg_table_name: collection.into(),
            tg_when: "AFTER".into(),
            variables: HashMap::new(),
        }
    }

    /// Create bindings for a STATEMENT-level trigger (no NEW/OLD row).
    pub fn statement(collection: &str, tg_op: &str) -> Self {
        Self {
            new_row: None,
            old_row: None,
            tg_op: tg_op.into(),
            tg_table_name: collection.into(),
            tg_when: "AFTER".into(),
            variables: HashMap::new(),
        }
    }

    /// Create bindings for an AFTER DELETE trigger.
    pub fn after_delete(collection: &str, old_row: HashMap<String, Value>) -> Self {
        Self {
            new_row: None,
            old_row: Some(old_row),
            tg_op: "DELETE".into(),
            tg_table_name: collection.into(),
            tg_when: "AFTER".into(),
            variables: HashMap::new(),
        }
    }

    /// Substitute NEW.field, OLD.field, TG_OP, TG_TABLE_NAME, TG_WHEN in SQL text.
    ///
    /// Replaces:
    /// - `NEW.field_name` → SQL literal of the field value
    /// - `OLD.field_name` → SQL literal of the field value
    /// - `TG_OP` → 'INSERT' / 'UPDATE' / 'DELETE'
    /// - `TG_TABLE_NAME` → 'collection_name'
    /// - `TG_WHEN` → 'BEFORE' / 'AFTER'
    /// - `COALESCE(NEW.field, OLD.field)` handled naturally since each is replaced
    pub fn substitute(&self, sql: &str) -> String {
        SqlBindingScanner {
            bindings: self,
            sql,
        }
        .scan()
    }

    pub(crate) fn new_row(&self) -> Option<&HashMap<String, Value>> {
        self.new_row.as_ref()
    }

    pub(crate) fn old_row(&self) -> Option<&HashMap<String, Value>> {
        self.old_row.as_ref()
    }

    pub(crate) fn tg_op(&self) -> &str {
        &self.tg_op
    }

    pub(crate) fn tg_table_name(&self) -> &str {
        &self.tg_table_name
    }

    pub(crate) fn tg_when(&self) -> &str {
        &self.tg_when
    }
}

/// Single-pass lexical scanner for trigger/procedure bindings.
///
/// Only unquoted ASCII identifiers are candidates.  Replacement precedence is
/// row references, then user variables, then reserved TG variables; inserted
/// replacement text is copied directly and is never scanned again.
struct SqlBindingScanner<'a> {
    bindings: &'a RowBindings,
    sql: &'a str,
}

impl SqlBindingScanner<'_> {
    fn scan(&self) -> String {
        let bytes = self.sql.as_bytes();
        let mut output = String::with_capacity(self.sql.len());
        let mut cursor = 0;
        while cursor < bytes.len() {
            let opaque_end = match bytes[cursor] {
                b'\'' => Some(consume_quoted(bytes, cursor, b'\'')),
                b'"' => Some(consume_quoted(bytes, cursor, b'"')),
                b'-' if bytes.get(cursor + 1) == Some(&b'-') => {
                    Some(consume_line_comment(bytes, cursor))
                }
                b'/' if bytes.get(cursor + 1) == Some(&b'*') => {
                    Some(consume_block_comment(bytes, cursor))
                }
                b'$' => consume_dollar_quote(self.sql, cursor),
                _ => None,
            };
            if let Some(end) = opaque_end {
                output.push_str(&self.sql[cursor..end]);
                cursor = end;
                continue;
            }

            if self.sql[cursor..]
                .chars()
                .next()
                .is_some_and(is_identifier_start)
            {
                let token_end = consume_identifier(self.sql, cursor);
                if let Some((replacement, end)) = self.qualified_replacement(cursor, token_end) {
                    push_replacement(&mut output, &replacement);
                    cursor = end;
                    continue;
                }
                let token = &self.sql[cursor..token_end];
                if let Some(replacement) = self.standalone_replacement(token) {
                    push_replacement(&mut output, &replacement);
                } else {
                    output.push_str(token);
                }
                cursor = token_end;
                continue;
            }

            let char_len = self.sql[cursor..].chars().next().map_or(1, char::len_utf8);
            output.push_str(&self.sql[cursor..cursor + char_len]);
            cursor += char_len;
        }
        output
    }

    fn qualified_replacement(&self, start: usize, qualifier_end: usize) -> Option<(String, usize)> {
        let qualifier = &self.sql[start..qualifier_end];
        let row = if qualifier.eq_ignore_ascii_case("NEW") {
            self.bindings.new_row.as_ref()?
        } else if qualifier.eq_ignore_ascii_case("OLD") {
            self.bindings.old_row.as_ref()?
        } else {
            return None;
        };
        let bytes = self.sql.as_bytes();
        let dot = skip_ascii_whitespace(bytes, qualifier_end);
        if bytes.get(dot) != Some(&b'.') {
            return None;
        }
        let field_start = skip_ascii_whitespace(bytes, dot + 1);
        if !self.sql[field_start..]
            .chars()
            .next()
            .is_some_and(is_identifier_start)
        {
            return None;
        }
        let field_end = consume_identifier(self.sql, field_start);
        let field = &self.sql[field_start..field_end];
        let value = row.get(field).or_else(|| {
            let folded = field.to_lowercase();
            row.iter()
                .filter(|(name, _)| name.to_lowercase() == folded)
                .min_by(|(left, _), (right, _)| left.cmp(right))
                .map(|(_, value)| value)
        })?;
        Some((binding_sql_literal(value), field_end))
    }

    fn standalone_replacement(&self, token: &str) -> Option<String> {
        if let Some(value) = self.bindings.variables.get(&token.to_lowercase()) {
            return Some(value.clone());
        }
        let value = if token.eq_ignore_ascii_case("TG_OP") {
            &self.bindings.tg_op
        } else if token.eq_ignore_ascii_case("TG_TABLE_NAME") {
            &self.bindings.tg_table_name
        } else if token.eq_ignore_ascii_case("TG_WHEN") {
            &self.bindings.tg_when
        } else {
            return None;
        };
        Some(Value::String(value.clone()).to_sql_literal())
    }
}

/// Format a bound trigger or procedure `Value` as a typed SQL literal when
/// its plain form would read back as untyped text (`TIMESTAMP`, `TIMESTAMPTZ`,
/// `UUID`, `BYTEA`, `DURATION`, whole `DECIMAL`).
pub(crate) fn binding_sql_literal(value: &Value) -> String {
    nodedb_sql::params::ParamValue::typed_from_value(value)
        .as_ref()
        .and_then(nodedb_sql::params_typed::typed_param_sql_literal)
        .unwrap_or_else(|| value.to_sql_literal())
}

/// Append a binding's `replacement` text to `output`. A negative value is
/// wrapped in parentheses, so it never joins a `-` before it into `--`,
/// which starts a comment, and stays one value next to any operator.
fn push_replacement(output: &mut String, replacement: &str) {
    if replacement.starts_with('-') {
        output.push('(');
        output.push_str(replacement);
        output.push(')');
    } else {
        output.push_str(replacement);
    }
}

fn consume_quoted(bytes: &[u8], start: usize, quote: u8) -> usize {
    let mut cursor = start + 1;
    while cursor < bytes.len() {
        if bytes[cursor] == quote {
            if bytes.get(cursor + 1) == Some(&quote) {
                cursor += 2;
            } else {
                return cursor + 1;
            }
        } else {
            cursor += 1;
        }
    }
    bytes.len()
}

fn consume_dollar_quote(sql: &str, start: usize) -> Option<usize> {
    let rest = &sql[start..];
    let close = rest[1..].find('$')? + 1;
    let tag = &rest[..=close];
    let tag_body = &tag[1..tag.len() - 1];
    if !tag_body.is_empty()
        && (!tag_body
            .chars()
            .next()
            .is_some_and(|ch| ch == '_' || ch.is_alphabetic())
            || !tag_body.chars().all(|ch| ch == '_' || ch.is_alphanumeric()))
    {
        return None;
    }
    let body_start = start + tag.len();
    Some(
        sql[body_start..]
            .find(tag)
            .map_or(sql.len(), |offset| body_start + offset + tag.len()),
    )
}

fn consume_line_comment(bytes: &[u8], start: usize) -> usize {
    bytes[start..]
        .iter()
        .position(|byte| *byte == b'\n')
        .map_or(bytes.len(), |offset| start + offset)
}

fn consume_block_comment(bytes: &[u8], start: usize) -> usize {
    let mut cursor = start + 2;
    let mut depth = 1usize;
    while cursor + 1 < bytes.len() {
        match (bytes[cursor], bytes[cursor + 1]) {
            (b'/', b'*') => {
                depth += 1;
                cursor += 2;
            }
            (b'*', b'/') => {
                depth -= 1;
                cursor += 2;
                if depth == 0 {
                    return cursor;
                }
            }
            _ => cursor += 1,
        }
    }
    bytes.len()
}

fn is_identifier_start(ch: char) -> bool {
    ch == '_' || ch.is_alphabetic()
}

fn consume_identifier(input: &str, start: usize) -> usize {
    input[start..]
        .char_indices()
        .find_map(|(offset, ch)| {
            (offset > 0 && !(ch == '_' || ch == '$' || ch.is_alphanumeric()))
                .then_some(start + offset)
        })
        .unwrap_or(input.len())
}

#[cfg(test)]
#[path = "bindings_tests.rs"]
mod tests;
