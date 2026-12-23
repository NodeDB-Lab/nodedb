// SPDX-License-Identifier: Apache-2.0

//! The recursive-descent scanner behind the object-literal entry points:
//! whitespace, identifiers, strings, numbers, nested objects, and arrays.

use std::collections::HashMap;

use nodedb_types::Value;

use crate::error::SqlError;

use super::template::Literal;
use super::typed::{LiteralType, parse_cast};

/// Maximum nesting depth for nested objects and arrays in an object literal.
pub(super) const MAX_OBJECT_DEPTH: usize = 64;

fn depth_exceeded() -> SqlError {
    SqlError::Parse {
        detail: format!("object literal nesting exceeds maximum depth of {MAX_OBJECT_DEPTH}"),
    }
}

pub(super) fn skip_ws(chars: &[char], pos: &mut usize) {
    while *pos < chars.len() && chars[*pos].is_ascii_whitespace() {
        *pos += 1;
    }
}

fn parse_ident(chars: &[char], pos: &mut usize) -> String {
    let mut s = String::new();
    while *pos < chars.len() {
        let c = chars[*pos];
        if c.is_ascii_alphanumeric() || c == '_' || c == '.' {
            s.push(c);
            *pos += 1;
        } else {
            break;
        }
    }
    s
}

fn parse_string(chars: &[char], pos: &mut usize) -> Result<String, SqlError> {
    // Expect opening single-quote
    if *pos >= chars.len() || chars[*pos] != '\'' {
        return Err(SqlError::Parse {
            detail: format!(
                "expected single quote at position {}, found {:?}",
                pos,
                chars.get(*pos)
            ),
        });
    }
    *pos += 1; // consume opening quote
    let mut s = String::new();
    loop {
        if *pos >= chars.len() {
            return Err(SqlError::Parse {
                detail: "unterminated string literal".to_string(),
            });
        }
        if chars[*pos] == '\'' {
            *pos += 1; // consume quote
            // SQL escaped quote: '' → '
            if *pos < chars.len() && chars[*pos] == '\'' {
                s.push('\'');
                *pos += 1;
            } else {
                break; // end of string
            }
        } else {
            s.push(chars[*pos]);
            *pos += 1;
        }
    }
    Ok(s)
}

fn parse_double_quoted_string(chars: &[char], pos: &mut usize) -> Result<String, SqlError> {
    if *pos >= chars.len() || chars[*pos] != '"' {
        return Err(SqlError::Parse {
            detail: format!(
                "expected double quote at position {}, found {:?}",
                pos,
                chars.get(*pos)
            ),
        });
    }
    *pos += 1;
    let mut s = String::new();
    loop {
        if *pos >= chars.len() {
            return Err(SqlError::Parse {
                detail: "unterminated double-quoted string literal".to_string(),
            });
        }
        match chars[*pos] {
            '"' => {
                *pos += 1;
                if *pos < chars.len() && chars[*pos] == '"' {
                    s.push('"');
                    *pos += 1;
                } else {
                    break;
                }
            }
            c => {
                s.push(c);
                *pos += 1;
            }
        }
    }
    Ok(s)
}

fn parse_number(chars: &[char], pos: &mut usize) -> Result<Value, SqlError> {
    let start = *pos;
    if *pos < chars.len() && chars[*pos] == '-' {
        *pos += 1;
    }
    while *pos < chars.len() && chars[*pos].is_ascii_digit() {
        *pos += 1;
    }
    let mut is_float = *pos < chars.len() && chars[*pos] == '.';
    if is_float {
        *pos += 1; // consume '.'
        while *pos < chars.len() && chars[*pos].is_ascii_digit() {
            *pos += 1;
        }
    }
    // An exponent (`1.5e0`, `2E-3`) makes a float: the spelling a bound
    // float parameter takes.
    if matches!(chars.get(*pos), Some(&('e' | 'E'))) {
        let mut at = *pos + 1;
        if matches!(chars.get(at), Some(&('+' | '-'))) {
            at += 1;
        }
        if chars.get(at).is_some_and(char::is_ascii_digit) {
            while chars.get(at).is_some_and(char::is_ascii_digit) {
                at += 1;
            }
            *pos = at;
            is_float = true;
        }
    }
    let raw: String = chars[start..*pos].iter().collect();
    if is_float {
        raw.parse::<f64>()
            .map(Value::Float)
            .map_err(|_| SqlError::Parse {
                detail: format!("invalid float: {raw}"),
            })
    } else {
        raw.parse::<i64>()
            .map(Value::Integer)
            .map_err(|_| SqlError::Parse {
                detail: format!("invalid integer: {raw}"),
            })
    }
}

fn parse_array(chars: &[char], pos: &mut usize, depth: usize) -> Result<Vec<Literal>, SqlError> {
    if depth >= MAX_OBJECT_DEPTH {
        return Err(depth_exceeded());
    }
    // Expect '['
    if *pos >= chars.len() || chars[*pos] != '[' {
        return Err(SqlError::Parse {
            detail: format!(
                "expected '[' at position {pos}, found {:?}",
                chars.get(*pos)
            ),
        });
    }
    *pos += 1; // consume '['
    let mut items = Vec::new();
    loop {
        skip_ws(chars, pos);
        if *pos >= chars.len() {
            return Err(SqlError::Parse {
                detail: "unterminated array literal".to_string(),
            });
        }
        if chars[*pos] == ']' {
            *pos += 1; // consume ']'
            break;
        }
        // trailing comma already consumed; skip it
        if chars[*pos] == ',' {
            *pos += 1;
            continue;
        }
        let val = parse_value(chars, pos, depth + 1)?;
        items.push(val);
        skip_ws(chars, pos);
        if *pos < chars.len() && chars[*pos] == ',' {
            *pos += 1; // consume ','
        }
    }
    Ok(items)
}

pub(super) fn parse_object(
    chars: &[char],
    pos: &mut usize,
    depth: usize,
) -> Result<HashMap<String, Literal>, SqlError> {
    if depth >= MAX_OBJECT_DEPTH {
        return Err(depth_exceeded());
    }
    // Expect '{'
    if *pos >= chars.len() || chars[*pos] != '{' {
        return Err(SqlError::Parse {
            detail: format!(
                "expected '{{' at position {pos}, found {:?}",
                chars.get(*pos)
            ),
        });
    }
    *pos += 1; // consume '{'
    let mut map = HashMap::new();
    loop {
        skip_ws(chars, pos);
        if *pos >= chars.len() {
            return Err(SqlError::Parse {
                detail: "unterminated object literal".to_string(),
            });
        }
        if chars[*pos] == '}' {
            *pos += 1; // consume '}'
            break;
        }
        // Trailing comma: skip and re-check for '}'
        if chars[*pos] == ',' {
            *pos += 1;
            continue;
        }

        // Parse key (identifier or JSON-style quoted key).
        skip_ws(chars, pos);
        if *pos >= chars.len() {
            return Err(SqlError::Parse {
                detail: "expected key, reached end of input".to_string(),
            });
        }
        let key = if chars[*pos] == '"' {
            parse_double_quoted_string(chars, pos)?
        } else {
            let first = chars[*pos];
            if !(first.is_ascii_alphabetic() || first == '_') {
                return Err(SqlError::Parse {
                    detail: format!("expected identifier key at position {pos}, found '{first}'"),
                });
            }
            parse_ident(chars, pos)
        };
        if key.is_empty() {
            return Err(SqlError::Parse {
                detail: format!("expected non-empty key at position {pos}"),
            });
        }

        // Expect ':'
        skip_ws(chars, pos);
        if *pos >= chars.len() || chars[*pos] != ':' {
            return Err(SqlError::Parse {
                detail: format!(
                    "expected ':' after key '{key}' at position {pos}, found {:?}",
                    chars.get(*pos)
                ),
            });
        }
        *pos += 1; // consume ':'

        // Parse value
        skip_ws(chars, pos);
        if *pos >= chars.len() {
            return Err(SqlError::Parse {
                detail: format!("expected value for key '{key}', reached end of input"),
            });
        }
        if chars[*pos] == '}' || chars[*pos] == ',' {
            return Err(SqlError::Parse {
                detail: format!("expected value for key '{key}', found '{}'", chars[*pos]),
            });
        }
        let val = parse_value(chars, pos, depth + 1)?;
        map.insert(key, val);

        // Optional comma
        skip_ws(chars, pos);
        if *pos < chars.len() && chars[*pos] == ',' {
            *pos += 1;
        }
    }
    Ok(map)
}

fn parse_value(chars: &[char], pos: &mut usize, depth: usize) -> Result<Literal, SqlError> {
    skip_ws(chars, pos);
    match chars.get(*pos) {
        // `$N`: a parameter reference, bound by the statement.
        Some(&'$') => return parse_param(chars, pos).map(Literal::Param),
        Some(&'{') => return parse_object(chars, pos, depth).map(Literal::Object),
        Some(&'[') => return parse_array(chars, pos, depth).map(Literal::Array),
        _ => {}
    }
    let start = *pos;
    match parse_scalar(chars, pos) {
        Ok(val) => {
            let mut look = *pos;
            skip_ws(chars, &mut look);
            if matches!(chars.get(look), None | Some(',' | '}' | ']')) {
                Ok(Literal::Value(val))
            } else {
                *pos = start;
                scan_balanced_expr(chars, pos).map(Literal::Expr)
            }
        }
        Err(err) => {
            if matches!(err, SqlError::InvalidTextRepresentation { .. }) {
                return Err(err);
            }
            *pos = start;
            let Ok(raw) = scan_balanced_expr(chars, pos) else {
                *pos = start;
                return Err(err);
            };
            if looks_like_sql_expr(&raw) {
                Ok(Literal::Expr(raw))
            } else {
                *pos = start;
                Err(err)
            }
        }
    }
}

/// Returns true when a scanned raw token looks like a SQL expression rather
/// than an unrecognized bare identifier.
fn looks_like_sql_expr(raw: &str) -> bool {
    let lower = raw.trim().to_ascii_lowercase();
    if matches!(
        lower.as_str(),
        "current_timestamp" | "current_date" | "current_user" | "session_user" | "current_database"
    ) {
        return true;
    }
    let mut in_single = false;
    let mut in_double = false;
    for ch in raw.chars() {
        match ch {
            '\'' if !in_double => in_single = !in_single,
            '"' if !in_single => in_double = !in_double,
            _ if !in_single && !in_double => {
                if matches!(ch, '(' | '+' | '-' | '*' | '/' | '%' | '|' | ':' | '.') {
                    return true;
                }
            }
            _ => {}
        }
    }
    false
}

/// Scan a balanced SQL expression up to the next top-level `,`, `}`, or `]`.
fn scan_balanced_expr(chars: &[char], pos: &mut usize) -> Result<String, SqlError> {
    let start = *pos;
    let mut paren = 0usize;
    let mut bracket = 0usize;
    let mut brace = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    while *pos < chars.len() {
        let ch = chars[*pos];
        if in_single {
            if ch == '\'' {
                if chars.get(*pos + 1) == Some(&'\'') {
                    *pos += 2;
                    continue;
                }
                in_single = false;
            }
            *pos += 1;
            continue;
        }
        if in_double {
            if ch == '"' {
                if chars.get(*pos + 1) == Some(&'"') {
                    *pos += 2;
                    continue;
                }
                in_double = false;
            }
            *pos += 1;
            continue;
        }
        match ch {
            '\'' => in_single = true,
            '"' => in_double = true,
            '(' => paren += 1,
            ')' => {
                paren = paren.checked_sub(1).ok_or_else(|| SqlError::Parse {
                    detail: format!("unmatched ')' at position {pos} in object literal"),
                })?;
            }
            '[' => bracket += 1,
            ']' => {
                if paren == 0 && bracket == 0 && brace == 0 {
                    break;
                }
                bracket = bracket.checked_sub(1).ok_or_else(|| SqlError::Parse {
                    detail: format!("unmatched ']' at position {pos} in object literal"),
                })?;
            }
            '{' => brace += 1,
            '}' => {
                if paren == 0 && bracket == 0 && brace == 0 {
                    break;
                }
                brace = brace.checked_sub(1).ok_or_else(|| SqlError::Parse {
                    detail: format!("unmatched '}}' at position {pos} in object literal"),
                })?;
            }
            ',' if paren == 0 && bracket == 0 && brace == 0 => break,
            _ => {}
        }
        *pos += 1;
    }
    if in_single || in_double {
        return Err(SqlError::Parse {
            detail: "unterminated string literal in object literal expression".to_string(),
        });
    }
    if paren != 0 || bracket != 0 || brace != 0 {
        return Err(SqlError::Parse {
            detail: "unbalanced delimiters in object literal expression".to_string(),
        });
    }
    let raw: String = chars.get(start..*pos).unwrap_or_default().iter().collect();
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(SqlError::Parse {
            detail: format!("expected expression at position {start}"),
        });
    }
    Ok(trimmed.to_string())
}

/// A `$N` parameter reference at `pos`: its 1-based index.
fn parse_param(chars: &[char], pos: &mut usize) -> Result<usize, SqlError> {
    let start = *pos;
    *pos += 1; // consume '$'
    while *pos < chars.len() && chars[*pos].is_ascii_digit() {
        *pos += 1;
    }
    let digits: String = chars
        .get(start + 1..*pos)
        .unwrap_or_default()
        .iter()
        .collect();
    match digits.parse::<usize>() {
        Ok(n) if n >= 1 => Ok(n),
        _ => Err(SqlError::Parse {
            detail: format!("invalid parameter reference '${digits}' in object literal"),
        }),
    }
}

fn parse_scalar(chars: &[char], pos: &mut usize) -> Result<Value, SqlError> {
    if *pos >= chars.len() {
        return Err(SqlError::Parse {
            detail: "unexpected end of input while parsing value".to_string(),
        });
    }
    match chars[*pos] {
        // `'...'` is a string; `'...'::uuid` is the typed value it spells.
        '\'' => {
            let text = parse_string(chars, pos)?;
            match parse_cast(chars, pos)? {
                Some(ty) => ty.value(&text),
                None => Ok(Value::String(text)),
            }
        }
        // A number; `12.50::decimal` is the exact decimal of its digits,
        // `2::float8` the float.
        '-' | '0'..='9' => {
            let start = *pos;
            let number = parse_number(chars, pos)?;
            let end = *pos;
            match parse_cast(chars, pos)? {
                Some(ty @ (LiteralType::Decimal | LiteralType::Float8)) => {
                    let digits: String = chars.get(start..end).unwrap_or_default().iter().collect();
                    ty.value(&digits)
                }
                Some(other) => Err(SqlError::Parse {
                    detail: format!("a number cannot be cast to {other:?} in an object literal"),
                }),
                None => Ok(number),
            }
        }
        _ => {
            // bare word: true / false / null / a typed string (`UUID '...'`)
            let word = parse_ident(chars, pos);
            if let Some(ty) = LiteralType::named(&word) {
                skip_ws(chars, pos);
                if chars.get(*pos) == Some(&'\'') {
                    let text = parse_string(chars, pos)?;
                    return ty.value(&text);
                }
            }
            if word.eq_ignore_ascii_case("true") {
                Ok(Value::Bool(true))
            } else if word.eq_ignore_ascii_case("false") {
                Ok(Value::Bool(false))
            } else if word.eq_ignore_ascii_case("null") {
                Ok(Value::Null)
            } else if word.is_empty() {
                Err(SqlError::Parse {
                    detail: format!("unexpected character '{}' at position {pos}", chars[*pos]),
                })
            } else {
                Err(SqlError::Parse {
                    detail: format!("unknown bare word: '{word}'"),
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::object_literal::{
        parse_object_literal, parse_object_literal_array, parse_object_literal_array_complete,
        parse_object_literal_complete,
    };

    fn parse(s: &str) -> HashMap<String, Value> {
        parse_object_literal(s).unwrap().unwrap()
    }

    /// The prefix parser tolerates trailing input BY DESIGN — the
    /// function-argument rewriter depends on it — so the tolerance is pinned
    /// here rather than left as an accident of the implementation.
    #[test]
    fn the_prefix_parser_stops_at_the_matching_brace() {
        let fields = parse("{ a: 1 } and then some");
        assert_eq!(fields.len(), 1);
    }

    /// …and the strict form reports what the prefix parser would have thrown
    /// away, naming it so the author can see which part was rejected.
    #[test]
    fn the_strict_parser_reports_trailing_input() {
        let error = parse_object_literal_complete("{ a: 1 } RETURNING *")
            .expect("input starts with a brace")
            .expect_err("trailing input must not be accepted");
        let detail = error.to_string();
        assert!(
            detail.contains("RETURNING *"),
            "the error must name the leftover, got: {detail}"
        );
    }

    /// A statement terminator is not content, so it does not trip the check.
    #[test]
    fn the_strict_parser_accepts_a_trailing_semicolon() {
        assert!(
            parse_object_literal_complete("{ a: 1 };")
                .expect("input starts with a brace")
                .is_ok()
        );
    }

    /// A `}` inside a quoted value belongs to the value, so it must not be
    /// mistaken for the end of the literal.
    #[test]
    fn the_strict_parser_ignores_a_brace_inside_a_string() {
        let fields = parse_object_literal_complete("{ note: '} not the end' }")
            .expect("input starts with a brace")
            .expect("a brace inside a string is part of the value");
        assert_eq!(fields.len(), 1);
    }

    /// The array form gets the same contract, measured against the real
    /// closing bracket rather than the last one in the input.
    #[test]
    fn the_strict_array_parser_reports_trailing_input() {
        assert!(
            parse_object_literal_array_complete("[{ a: 1 }] RETURNING *")
                .expect("input starts with a bracket")
                .is_err()
        );
        assert!(
            parse_object_literal_array_complete("[{ note: 'x]y' }]")
                .expect("input starts with a bracket")
                .is_ok(),
            "a bracket inside a string must not be read as the array's end"
        );
    }

    #[test]
    fn simple_string_and_int() {
        let m = parse("{ name: 'Alice', age: 30 }");
        assert_eq!(m["name"], Value::String("Alice".to_string()));
        assert_eq!(m["age"], Value::Integer(30));
    }

    #[test]
    fn nested_object() {
        let m = parse("{ addr: { city: 'NYC' } }");
        let inner = match &m["addr"] {
            Value::Object(o) => o,
            _ => panic!("expected Object"),
        };
        assert_eq!(inner["city"], Value::String("NYC".to_string()));
    }

    #[test]
    fn array_value() {
        let m = parse("{ tags: ['a', 'b'] }");
        assert_eq!(
            m["tags"],
            Value::Array(vec![
                Value::String("a".to_string()),
                Value::String("b".to_string()),
            ])
        );
    }

    #[test]
    fn mixed_types() {
        let m = parse("{ a: 'str', b: 42, c: 2.78, d: true, e: false, f: null }");
        assert_eq!(m["a"], Value::String("str".to_string()));
        assert_eq!(m["b"], Value::Integer(42));
        assert_eq!(m["c"], Value::Float(2.78));
        assert_eq!(m["d"], Value::Bool(true));
        assert_eq!(m["e"], Value::Bool(false));
        assert_eq!(m["f"], Value::Null);
    }

    #[test]
    fn escaped_quotes() {
        let m = parse("{ name: 'O''Brien' }");
        assert_eq!(m["name"], Value::String("O'Brien".to_string()));
    }

    #[test]
    fn empty_object() {
        let m = parse("{ }");
        assert!(m.is_empty());
    }

    #[test]
    fn trailing_comma() {
        let m = parse("{ name: 'Alice', }");
        assert_eq!(m["name"], Value::String("Alice".to_string()));
    }

    #[test]
    fn not_an_object_returns_none() {
        assert!(parse_object_literal("not an object").is_none());
    }

    #[test]
    fn missing_value_returns_err() {
        let result = parse_object_literal("{ name: }");
        assert!(matches!(result, Some(Err(_))));
    }

    #[test]
    fn missing_key_returns_err() {
        let result = parse_object_literal("{ : 'val' }");
        assert!(matches!(result, Some(Err(_))));
    }

    #[test]
    fn negative_numbers() {
        let m = parse("{ x: -42, y: -2.78 }");
        assert_eq!(m["x"], Value::Integer(-42));
        assert_eq!(m["y"], Value::Float(-2.78));
    }

    #[test]
    fn nested_array_in_object() {
        let m = parse("{ data: { items: [1, 2, 3] } }");
        let inner = match &m["data"] {
            Value::Object(o) => o,
            _ => panic!("expected Object"),
        };
        assert_eq!(
            inner["items"],
            Value::Array(vec![
                Value::Integer(1),
                Value::Integer(2),
                Value::Integer(3),
            ])
        );
    }

    #[test]
    fn dotted_key() {
        let m = parse("{ metadata.source: 'web' }");
        assert_eq!(m["metadata.source"], Value::String("web".to_string()));
    }

    /// A cast or a typed string reads as the typed value it spells.
    #[test]
    fn typed_values_read_typed() {
        let uuid = "550e8400-e29b-41d4-a716-446655440000";
        let m = parse(&format!(
            "{{ a: '{uuid}'::uuid, b: UUID '{uuid}', c: '2024-01-02T03:04:05Z'::timestamptz, \
             d: TIMESTAMP '2024-01-02 03:04:05', e: '\\x01ff'::bytea, f: 12.50::decimal, \
             g: DECIMAL '0.10', h: ['{uuid}'::uuid] }}"
        ));
        let at = nodedb_types::NdbDateTime::parse("2024-01-02T03:04:05Z").unwrap();
        assert_eq!(m["a"], Value::Uuid(uuid.into()));
        assert_eq!(m["b"], Value::Uuid(uuid.into()));
        assert_eq!(m["c"], Value::DateTime(at));
        assert_eq!(m["d"], Value::NaiveDateTime(at));
        assert_eq!(m["e"], Value::Bytes(vec![1, 0xff]));
        assert_eq!(m["f"], Value::Decimal("12.50".parse().unwrap()));
        assert_eq!(m["g"], Value::Decimal("0.10".parse().unwrap()));
        assert_eq!(m["h"], Value::Array(vec![Value::Uuid(uuid.into())]));
    }

    /// The `FLOAT8` cast form reads as the float, the form a bound
    /// non-finite float takes.
    #[test]
    fn a_float8_cast_reads_as_the_float() {
        let m = parse(
            "{ a: 'NaN'::FLOAT8, b: 'Infinity'::float8, c: ['-Infinity'::FLOAT8], d: 2::float8 }",
        );
        assert!(matches!(m["a"], Value::Float(f) if f.is_nan()));
        assert_eq!(m["b"], Value::Float(f64::INFINITY));
        assert_eq!(m["c"], Value::Array(vec![Value::Float(f64::NEG_INFINITY)]));
        assert_eq!(m["d"], Value::Float(2.0));
    }

    #[test]
    fn an_exponent_reads_as_a_float() {
        let m = parse("{ a: 1.5e0, b: 2e0, c: -3E-1 }");
        assert_eq!(m["a"], Value::Float(1.5));
        assert_eq!(m["b"], Value::Float(2.0));
        assert_eq!(m["c"], Value::Float(-0.3));
    }

    #[test]
    fn invalid_typed_text_and_unknown_casts_are_refused() {
        assert!(matches!(
            parse_object_literal("{ a: 'x'::uuid }"),
            Some(Err(SqlError::InvalidTextRepresentation { .. }))
        ));
        assert!(matches!(
            parse_object_literal("{ a: 'x'::text }"),
            Some(Err(_))
        ));
    }

    #[test]
    fn parse_array_of_objects() {
        let result = parse_object_literal_array("[{ name: 'Alice' }, { name: 'Bob' }]")
            .unwrap()
            .unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result[0]["name"], Value::String("Alice".to_string()));
        assert_eq!(result[1]["name"], Value::String("Bob".to_string()));
    }

    #[test]
    fn parse_array_empty() {
        let result = parse_object_literal_array("[]").unwrap().unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn parse_array_not_array_returns_none() {
        assert!(parse_object_literal_array("{ name: 'Alice' }").is_none());
    }

    #[test]
    fn parse_array_non_object_element_returns_err() {
        let result = parse_object_literal_array("[42]");
        assert!(matches!(result, Some(Err(_))));
    }

    #[test]
    fn parse_array_trailing_comma() {
        let result = parse_object_literal_array("[{ a: 1 }, { b: 2 },]")
            .unwrap()
            .unwrap();
        assert_eq!(result.len(), 2);
    }

    #[test]
    fn object_and_array_nesting_enforce_max_depth() {
        let make_nested_object = |levels: usize| -> String {
            let mut s = "1".to_string();
            for _ in 0..levels {
                s = format!("{{ a: {s} }}");
            }
            s
        };
        let make_nested_array = |levels: usize| -> String {
            format!("{{ a: {}1{} }}", "[".repeat(levels), "]".repeat(levels))
        };

        assert!(
            parse_object_literal(&make_nested_object(MAX_OBJECT_DEPTH))
                .expect("starts with brace")
                .is_ok()
        );
        let err = parse_object_literal(&make_nested_object(MAX_OBJECT_DEPTH + 1))
            .expect("starts with brace")
            .expect_err("depth beyond MAX_OBJECT_DEPTH must fail");
        assert!(err.to_string().contains("maximum depth"), "{err}");

        let deep_err = parse_object_literal(&make_nested_object(200))
            .expect("starts with brace")
            .expect_err("deep nesting must return parse error without overflowing");
        assert!(matches!(deep_err, SqlError::Parse { .. }), "{deep_err:?}");

        assert!(
            parse_object_literal(&make_nested_array(MAX_OBJECT_DEPTH - 1))
                .expect("starts with brace")
                .is_ok()
        );
        let arr_err = parse_object_literal(&make_nested_array(MAX_OBJECT_DEPTH))
            .expect("starts with brace")
            .expect_err("array nesting at MAX_OBJECT_DEPTH inside root object must fail");
        assert!(arr_err.to_string().contains("maximum depth"), "{arr_err}");

        let batch_ok = format!("[{}]", make_nested_object(MAX_OBJECT_DEPTH - 1));
        assert!(
            parse_object_literal_array(&batch_ok)
                .expect("starts with bracket")
                .is_ok()
        );
        let batch_err = format!("[{}]", make_nested_object(MAX_OBJECT_DEPTH));
        assert!(
            parse_object_literal_array(&batch_err)
                .expect("starts with bracket")
                .is_err()
        );
    }

    #[test]
    fn template_parser_scans_sql_expressions() {
        use crate::parser::object_literal::{Literal, parse_object_template_complete};

        let tpl = parse_object_template_complete(
            "{ ts: now(), sum: 1 + 2, msg: concat('a,b}', 'c'), ref: NEW.id }",
        )
        .expect("starts with brace")
        .expect("parses");

        assert_eq!(tpl.get("ts"), Some(&Literal::Expr("now()".to_string())));
        assert_eq!(tpl.get("sum"), Some(&Literal::Expr("1 + 2".to_string())));
        assert_eq!(
            tpl.get("msg"),
            Some(&Literal::Expr("concat('a,b}', 'c')".to_string()))
        );
        assert_eq!(tpl.get("ref"), Some(&Literal::Expr("NEW.id".to_string())));
        assert!(tpl.get("ts").unwrap().clone().into_value().is_err());
    }
}
