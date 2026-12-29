// SPDX-License-Identifier: Apache-2.0

//! Parser for PostgreSQL text-format array literals (`{1,2}`, `{"a,b",NULL}`).
//!
//! Used both by the SQL planner (for text-format `ANY('{1,3}')` literals and
//! `'...'::T[]` casts) and by the pgwire bind layer (for text-format array
//! parameters). Enforces PostgreSQL's quoting, escape, unquoted `NULL`, and
//! rectangular multi-dimensional rules without heap-unbounded recursion.

use crate::Value;

/// Maximum array nesting depth permitted by PostgreSQL (`MAXDIM`).
pub const MAX_ARRAY_DIMS: usize = 6;

/// One parsed node of a PostgreSQL `{...}` array literal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgArrayItem {
    /// Unquoted `NULL` (any ASCII case, with no backslash escape).
    Null,
    /// Unquoted or double-quoted element text, with escapes decoded.
    Text(String),
    /// Nested sub-array in a multi-dimensional array literal.
    Array(Vec<PgArrayItem>),
}

/// Errors produced when parsing a PostgreSQL `{...}` array text literal.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PgArrayTextError {
    #[error("array value must start with \"{{\": {detail}")]
    Syntax { detail: String },
    #[error("number of array dimensions exceeds the maximum allowed ({MAX_ARRAY_DIMS})")]
    TooManyDimensions,
}

/// `items` as PostgreSQL array text, the form [`parse_pg_array`] reads.
///
/// An element prints as its own text, quoted when it holds a character the
/// array syntax uses, and a NULL element prints as `NULL`.
pub fn format_pg_array(items: &[Value]) -> String {
    let elements: Vec<String> = items
        .iter()
        .map(|item| match item {
            Value::Null => "NULL".to_string(),
            Value::Array(nested) => format_pg_array(nested),
            Value::Bool(b) => if *b { "t" } else { "f" }.to_string(),
            Value::Bytes(bytes) => quoted_element(&crate::bytea_text::format_bytea_hex(bytes)),
            Value::NaiveDateTime(dt) => quoted_element(&dt.to_pg_timestamp()),
            Value::DateTime(dt) => quoted_element(&dt.to_pg_timestamptz()),
            Value::Duration(d) => quoted_element(&d.to_pg_interval()),
            Value::Object(_) => quoted_element(&serde_json::Value::from(item.clone()).to_string()),
            Value::String(s) | Value::Uuid(s) | Value::Ulid(s) | Value::Regex(s) => {
                quoted_element(s)
            }
            Value::Float(f) => crate::value::float8_text(*f),
            other => quoted_element(&other.to_string()),
        })
        .collect();
    format!("{{{}}}", elements.join(","))
}

fn quoted_element(text: &str) -> String {
    let plain = !text.is_empty()
        && !text.eq_ignore_ascii_case("null")
        && !text
            .chars()
            .any(|c| c.is_whitespace() || matches!(c, ',' | '{' | '}' | '"' | '\\'));
    if plain {
        text.to_string()
    } else {
        format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\""))
    }
}

/// Parse a PostgreSQL `{...}` array literal into its nested items.
///
/// Leading and trailing ASCII whitespace around the outer `{...}` is ignored.
/// An empty `{}` (or `{   }`) returns an empty `Vec`. Nested braces yield
/// [`PgArrayItem::Array`] nodes whose sub-arrays must have uniform rectangular
/// dimensions across every level, matching PostgreSQL's `array_in`.
pub fn parse_pg_array(text: &str) -> Result<Vec<PgArrayItem>, PgArrayTextError> {
    let trimmed = text.trim();
    if !trimmed.starts_with('{') {
        return Err(PgArrayTextError::Syntax {
            detail: "missing leading brace".into(),
        });
    }
    let mut parser = Parser {
        bytes: trimmed.as_bytes(),
        pos: 0,
    };
    let (items, _shape) = parser.parse_array(1)?;
    parser.skip_ws();
    if parser.pos != parser.bytes.len() {
        return Err(PgArrayTextError::Syntax {
            detail: "junk after closing right brace".into(),
        });
    }
    Ok(items)
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum LevelKind {
    Empty,
    Scalar,
    SubArray(Vec<usize>),
}

struct Parser<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl Parser<'_> {
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn bump(&mut self) -> Option<u8> {
        let b = self.peek()?;
        self.pos += 1;
        Some(b)
    }

    fn skip_ws(&mut self) {
        while let Some(b) = self.peek() {
            if b.is_ascii_whitespace() {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    fn parse_array(
        &mut self,
        depth: usize,
    ) -> Result<(Vec<PgArrayItem>, Vec<usize>), PgArrayTextError> {
        if depth > MAX_ARRAY_DIMS {
            return Err(PgArrayTextError::TooManyDimensions);
        }
        if self.bump() != Some(b'{') {
            return Err(PgArrayTextError::Syntax {
                detail: "expected '{'".into(),
            });
        }
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            if depth > 1 {
                return Err(PgArrayTextError::Syntax {
                    detail: "empty sub-arrays are not allowed in multidimensional arrays".into(),
                });
            }
            return Ok((Vec::new(), vec![0]));
        }

        let mut items = Vec::new();
        let mut expected_kind = LevelKind::Empty;

        loop {
            self.skip_ws();
            match self.peek() {
                None => {
                    return Err(PgArrayTextError::Syntax {
                        detail: "unexpected end of array literal".into(),
                    });
                }
                Some(b'}') | Some(b',') => {
                    return Err(PgArrayTextError::Syntax {
                        detail: "unexpected empty element".into(),
                    });
                }
                Some(b'{') => {
                    let (sub_items, sub_shape) = self.parse_array(depth + 1)?;
                    match &expected_kind {
                        LevelKind::Empty => expected_kind = LevelKind::SubArray(sub_shape),
                        LevelKind::Scalar => {
                            return Err(PgArrayTextError::Syntax {
                                detail: "cannot mix scalar elements and sub-arrays".into(),
                            });
                        }
                        LevelKind::SubArray(prev) if *prev != sub_shape => {
                            return Err(PgArrayTextError::Syntax {
                                detail: "multidimensional arrays must have matching dimensions"
                                    .into(),
                            });
                        }
                        LevelKind::SubArray(_) => {}
                    }
                    items.push(PgArrayItem::Array(sub_items));
                }
                Some(b'"') => {
                    let s = self.parse_quoted()?;
                    match expected_kind {
                        LevelKind::Empty => expected_kind = LevelKind::Scalar,
                        LevelKind::Scalar => {}
                        LevelKind::SubArray(_) => {
                            return Err(PgArrayTextError::Syntax {
                                detail: "cannot mix sub-arrays and scalar elements".into(),
                            });
                        }
                    }
                    items.push(PgArrayItem::Text(s));
                }
                Some(_) => {
                    let item = self.parse_unquoted()?;
                    match expected_kind {
                        LevelKind::Empty => expected_kind = LevelKind::Scalar,
                        LevelKind::Scalar => {}
                        LevelKind::SubArray(_) => {
                            return Err(PgArrayTextError::Syntax {
                                detail: "cannot mix sub-arrays and scalar elements".into(),
                            });
                        }
                    }
                    items.push(item);
                }
            }

            self.skip_ws();
            match self.bump() {
                Some(b',') => continue,
                Some(b'}') => break,
                Some(other) => {
                    return Err(PgArrayTextError::Syntax {
                        detail: format!("unexpected byte 0x{other:02x} in array literal"),
                    });
                }
                None => {
                    return Err(PgArrayTextError::Syntax {
                        detail: "unterminated array literal".into(),
                    });
                }
            }
        }

        let mut shape = vec![items.len()];
        if let LevelKind::SubArray(sub_shape) = expected_kind {
            shape.extend(sub_shape);
        }
        Ok((items, shape))
    }

    fn parse_quoted(&mut self) -> Result<String, PgArrayTextError> {
        if self.bump() != Some(b'"') {
            return Err(PgArrayTextError::Syntax {
                detail: "expected '\"'".into(),
            });
        }
        let mut raw = Vec::new();
        loop {
            match self.bump() {
                Some(b'"') => {
                    return String::from_utf8(raw).map_err(|_| PgArrayTextError::Syntax {
                        detail: "invalid UTF-8 in quoted array element".into(),
                    });
                }
                Some(b'\\') => {
                    let escaped = self.bump().ok_or_else(|| PgArrayTextError::Syntax {
                        detail: "unterminated escape in quoted array element".into(),
                    })?;
                    raw.push(escaped);
                }
                Some(b) => raw.push(b),
                None => {
                    return Err(PgArrayTextError::Syntax {
                        detail: "unterminated quoted array element".into(),
                    });
                }
            }
        }
    }

    fn parse_unquoted(&mut self) -> Result<PgArrayItem, PgArrayTextError> {
        let mut raw = Vec::new();
        let mut escaped = false;
        let mut last_non_ws = 0usize;
        while let Some(b) = self.peek() {
            match b {
                b',' | b'}' => break,
                b'{' | b'"' => {
                    return Err(PgArrayTextError::Syntax {
                        detail: format!("unescaped '{}' in array element", b as char),
                    });
                }
                b'\\' => {
                    self.pos += 1;
                    let next = self.bump().ok_or_else(|| PgArrayTextError::Syntax {
                        detail: "unterminated escape in unquoted array element".into(),
                    })?;
                    raw.push(next);
                    escaped = true;
                    last_non_ws = raw.len();
                }
                _ => {
                    self.pos += 1;
                    raw.push(b);
                    if !b.is_ascii_whitespace() {
                        last_non_ws = raw.len();
                    }
                }
            }
        }
        raw.truncate(last_non_ws);
        if raw.is_empty() {
            return Err(PgArrayTextError::Syntax {
                detail: "empty unquoted array element".into(),
            });
        }
        let text = String::from_utf8(raw).map_err(|_| PgArrayTextError::Syntax {
            detail: "invalid UTF-8 in array element".into(),
        })?;
        if !escaped && text.eq_ignore_ascii_case("null") {
            Ok(PgArrayItem::Null)
        } else {
            Ok(PgArrayItem::Text(text))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn printed_arrays_read_back() {
        let text = |s: &str| Value::String(s.into());
        for (items, printed) in [
            (vec![], "{}"),
            (
                vec![Value::Integer(1), Value::Null, Value::Float(1.5)],
                "{1,NULL,1.5}",
            ),
            (
                vec![
                    text("a b"),
                    text("null"),
                    text(""),
                    text(r#"q"\"#),
                    text("é"),
                ],
                r#"{"a b","null","","q\"\\",é}"#,
            ),
            (
                vec![
                    Value::Array(vec![Value::Integer(1), Value::Integer(2)]),
                    Value::Array(vec![Value::Integer(3), Value::Integer(4)]),
                ],
                "{{1,2},{3,4}}",
            ),
            (vec![Value::Bool(true), Value::Bool(false)], "{t,f}"),
            (
                vec![
                    Value::NaiveDateTime(
                        crate::NdbDateTime::parse("2024-01-01T00:00:00Z").unwrap(),
                    ),
                    Value::DateTime(
                        crate::NdbDateTime::parse("2024-01-01T05:30:00.250000Z").unwrap(),
                    ),
                ],
                r#"{"2024-01-01 00:00:00","2024-01-01 05:30:00.25+00"}"#,
            ),
        ] {
            assert_eq!(format_pg_array(&items), printed);
            assert_eq!(parse_pg_array(printed).expect(printed).len(), items.len());
        }
    }

    fn text_items(items: Vec<PgArrayItem>) -> Vec<Option<String>> {
        items
            .into_iter()
            .map(|item| match item {
                PgArrayItem::Null => None,
                PgArrayItem::Text(s) => Some(s),
                PgArrayItem::Array(_) => panic!("unexpected nested array"),
            })
            .collect()
    }

    #[test]
    fn parses_empty_and_scalar_arrays() {
        assert_eq!(parse_pg_array("{}").unwrap(), Vec::<PgArrayItem>::new());
        assert_eq!(
            parse_pg_array("  {   }  ").unwrap(),
            Vec::<PgArrayItem>::new()
        );
        assert_eq!(
            text_items(parse_pg_array("{1,3}").unwrap()),
            vec![Some("1".into()), Some("3".into())]
        );
        assert_eq!(
            text_items(parse_pg_array("{ 1 , NULL , 3 }").unwrap()),
            vec![Some("1".into()), None, Some("3".into())]
        );
        assert_eq!(
            text_items(parse_pg_array("{1,null,3}").unwrap()),
            vec![Some("1".into()), None, Some("3".into())]
        );
    }

    #[test]
    fn parses_quoted_strings_escapes_and_null_lookalikes() {
        assert_eq!(
            text_items(parse_pg_array(r#"{"a,b","c\"d","e\\f","NULL","","hello world"}"#).unwrap()),
            vec![
                Some("a,b".into()),
                Some("c\"d".into()),
                Some("e\\f".into()),
                Some("NULL".into()),
                Some(String::new()),
                Some("hello world".into()),
            ]
        );
        assert_eq!(
            text_items(parse_pg_array(r"{\NULL,a\,b}").unwrap()),
            vec![Some("NULL".into()), Some("a,b".into())]
        );
    }

    #[test]
    fn parses_multidimensional_rectangular_arrays() {
        assert_eq!(
            parse_pg_array("{{1,2},{3,4}}").unwrap(),
            vec![
                PgArrayItem::Array(vec![
                    PgArrayItem::Text("1".into()),
                    PgArrayItem::Text("2".into()),
                ]),
                PgArrayItem::Array(vec![
                    PgArrayItem::Text("3".into()),
                    PgArrayItem::Text("4".into()),
                ]),
            ]
        );
    }

    #[test]
    fn rejects_malformed_array_literals() {
        for bad in [
            "",
            "1,2",
            "[1,2]",
            "{1",
            "{1,}",
            "{,1}",
            "{1,,2}",
            r#"{"unclosed}"#,
            "{1,{2}}",
            "{{1},{2,3}}",
            "{{}}",
            "{1} extra",
            "{{{{{{{1}}}}}}}",
            "{a{b}",
        ] {
            assert!(parse_pg_array(bad).is_err(), "expected error for `{bad}`");
        }
    }
}
