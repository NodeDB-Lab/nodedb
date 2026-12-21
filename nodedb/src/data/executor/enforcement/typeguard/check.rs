// SPDX-License-Identifier: BUSL-1.1

//! Typeguard validation: REQUIRED, type and CHECK against one document.

use nodedb_sql::parser::type_expr::value_matches_type;
use nodedb_types::Value;

use super::compiled::CompiledTypeGuard;
use crate::bridge::envelope::ErrorCode;

/// Validate a document against compiled typeguards.
///
/// `doc` is the document being written (INSERT/UPSERT: the full document,
/// UPDATE: the merged document with existing + updated fields).
/// `written_fields` is the set of field names in scope. For INSERT/UPSERT,
/// this is `None` (all fields are in scope). For UPDATE, it is `Some(&[...])`
/// containing the assigned and injected fields.
///
/// Checks in order:
/// 1. REQUIRED — field must be present and non-null
/// 2. Type check — value must match the type expression
/// 3. CHECK expression — SQL expression must evaluate to true
///
/// REQUIRED and type run only for a field in scope. A CHECK runs whenever its
/// field is present, since it may read other fields.
///
/// Returns `Ok(())` if all guards pass, or the first violation. A violation
/// names the collection each guard was compiled for.
pub fn check_type_guards(
    guards: &[CompiledTypeGuard],
    doc: &Value,
    written_fields: Option<&[String]>,
    crs: &nodedb_crs::CrsContext<'_>,
) -> Result<(), ErrorCode> {
    for guard in guards {
        let field_written = match written_fields {
            None => true,
            Some(fields) => fields.iter().any(|f| f == &guard.field),
        };

        // For UPDATE: skip type-only guards on fields not being written.
        if !field_written && !guard.has_check() {
            continue;
        }

        let clauses = guard.clauses()?;
        let value = resolve_field(doc, &guard.field);

        if field_written {
            if guard.required && matches!(value, None | Some(Value::Null)) {
                return Err(ErrorCode::TypeGuardViolation {
                    collection: guard.collection.clone(),
                    detail: format!("field '{}' is required but absent or null", guard.field),
                });
            }

            // Type check: only when the field is present.
            if let Some(val) = value
                && (!matches!(val, Value::Null) || guard.required)
                && !value_matches_type(val, &clauses.type_expr)
            {
                return Err(ErrorCode::TypeGuardViolation {
                    collection: guard.collection.clone(),
                    detail: format!(
                        "field '{}' must be {}, got {}",
                        guard.field,
                        guard.type_text,
                        value_type_name(val)
                    ),
                });
            }
        }

        // An absent optional field has nothing for its CHECK to validate.
        let field_absent = matches!(value, None | Some(Value::Null));
        if let Some((check_text, check_expr)) = clauses.check.as_ref()
            && (!field_absent || guard.required)
        {
            // An evaluation error keeps its own SQLSTATE, not this guard's
            // violation code, matching CHECK-constraint enforcement elsewhere.
            let result = check_expr.eval(doc, crs).map_err(ErrorCode::from)?;
            match result {
                Value::Bool(true) | Value::Null => {}
                _ => {
                    return Err(ErrorCode::TypeGuardViolation {
                        collection: guard.collection.clone(),
                        detail: format!(
                            "CHECK failed on '{}': {} (got {})",
                            guard.field,
                            check_text,
                            value_display(value)
                        ),
                    });
                }
            }
        }
    }

    Ok(())
}

/// Human-readable type name for a Value (used in error messages).
fn value_type_name(val: &Value) -> &'static str {
    match val {
        Value::Null => "NULL",
        Value::Bool(_) => "BOOL",
        Value::Integer(_) => "INT",
        Value::Float(_) => "FLOAT",
        Value::String(_) => "STRING",
        Value::Array(_) => "ARRAY",
        Value::Object(_) => "OBJECT",
        Value::Bytes(_) => "BYTES",
        Value::DateTime(_) => "TIMESTAMPTZ",
        Value::NaiveDateTime(_) => "TIMESTAMP",
        Value::Uuid(_) => "UUID",
        Value::Ulid(_) => "ULID",
        Value::Decimal(_) => "DECIMAL",
        Value::Duration(_) => "DURATION",
        Value::Geometry(_) => "GEOMETRY",
        Value::Set(_) => "SET",
        Value::Regex(_) => "REGEX",
        Value::Range { .. } => "RANGE",
        Value::Record { .. } => "RECORD",
        Value::ArrayCell(_) => "ARRAY_CELL",
        // Value is #[non_exhaustive]; future variants report as "UNKNOWN".
        _ => "UNKNOWN",
    }
}

/// Human-readable display of a field value for error messages.
fn value_display(val: Option<&Value>) -> String {
    match val {
        None => "absent".to_string(),
        Some(Value::Null) => "NULL".to_string(),
        Some(Value::Bool(b)) => b.to_string(),
        Some(Value::Integer(i)) => i.to_string(),
        Some(Value::Float(f)) => format!("{f}"),
        Some(Value::String(s)) => {
            // Truncate by characters: a byte index can split a multi-byte
            // character.
            if s.chars().count() > 50 {
                let head: String = s.chars().take(47).collect();
                format!("'{head}'...")
            } else {
                format!("'{s}'")
            }
        }
        Some(other) => format!("{} value", value_type_name(other)),
    }
}

/// Resolve a dot-path field name from a document value.
///
/// Supports nested paths like `"metadata.source"` by walking `Value::Object` maps.
/// Returns `None` if any segment is missing or if a non-object intermediate is encountered.
fn resolve_field<'a>(doc: &'a Value, path: &str) -> Option<&'a Value> {
    let mut current = doc;
    for segment in path.split('.') {
        match current {
            Value::Object(map) => {
                current = map.get(segment)?;
            }
            _ => return None,
        }
    }
    Some(current)
}

#[cfg(test)]
#[path = "check_tests.rs"]
mod tests;
