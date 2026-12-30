// SPDX-License-Identifier: Apache-2.0

//! UTF-8-safe tokenizer for SQL expression text.
//!
//! Iterates by `char` (not byte) to avoid panicking on multi-byte codepoints.
//! Supports: identifiers, numbers, string literals (with `''` escape), single
//! and two-char operators, parentheses, commas.

use nodedb_types::Value;

use super::error::ExprParseError;

/// A single token produced by the tokenizer.
#[derive(Debug, Clone)]
pub struct Token {
    pub text: String,
    pub kind: TokenKind,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum TokenKind {
    Ident,
    DoubleQuoted,
    Number,
    StringLit,
    LParen,
    RParen,
    Comma,
    Dot,
    Op,
}

/// Tokenize a SQL expression string into a list of [`Token`]s.
///
/// This implementation iterates over `char`s (via `char_indices`) so that
/// multi-byte UTF-8 codepoints are handled correctly. Slicing always uses
/// byte offsets returned by `char_indices`, which are guaranteed to be on
/// char boundaries.
pub fn tokenize(input: &str) -> Result<Vec<Token>, ExprParseError> {
    let input = &*nodedb_types::escape_string::plain_escape_strings(input);
    let chars: Vec<(usize, char)> = input.char_indices().collect();
    let mut tokens = Vec::new();
    let mut i = 0;

    while i < chars.len() {
        let (_, ch) = chars[i];

        // Skip whitespace.
        if ch.is_ascii_whitespace() {
            i += 1;
            continue;
        }

        // Single-char structural tokens.
        if ch == '(' {
            tokens.push(Token {
                text: "(".into(),
                kind: TokenKind::LParen,
            });
            i += 1;
            continue;
        }
        if ch == ')' {
            tokens.push(Token {
                text: ")".into(),
                kind: TokenKind::RParen,
            });
            i += 1;
            continue;
        }
        if ch == ',' {
            tokens.push(Token {
                text: ",".into(),
                kind: TokenKind::Comma,
            });
            i += 1;
            continue;
        }
        if ch == '.' && !(i + 1 < chars.len() && chars[i + 1].1.is_ascii_digit()) {
            tokens.push(Token {
                text: ".".into(),
                kind: TokenKind::Dot,
            });
            i += 1;
            continue;
        }

        // Two-char operators: <=, >=, !=, <>, ||
        if i + 1 < chars.len() {
            let (_, next_ch) = chars[i + 1];
            let two: String = [ch, next_ch].iter().collect();
            if matches!(two.as_str(), "<=" | ">=" | "!=" | "<>" | "||") {
                tokens.push(Token {
                    text: two,
                    kind: TokenKind::Op,
                });
                i += 2;
                continue;
            }
        }

        // Single-char operators.
        if matches!(ch, '+' | '-' | '*' | '/' | '%' | '=' | '<' | '>') {
            tokens.push(Token {
                text: ch.to_string(),
                kind: TokenKind::Op,
            });
            i += 1;
            continue;
        }

        // String literal (single-quoted).
        if ch == '\'' {
            let mut s = String::new();
            let mut closed = false;
            i += 1;
            while i < chars.len() {
                let (_, c) = chars[i];
                if c == '\'' {
                    // Check for '' escape.
                    if i + 1 < chars.len() && chars[i + 1].1 == '\'' {
                        s.push('\'');
                        i += 2;
                        continue;
                    }
                    closed = true;
                    i += 1;
                    break;
                }
                s.push(c);
                i += 1;
            }
            if !closed {
                return Err(ExprParseError::InvalidLiteral {
                    detail: "unterminated single-quoted literal".into(),
                });
            }
            tokens.push(Token {
                text: s,
                kind: TokenKind::StringLit,
            });
            continue;
        }

        // Double-quoted identifier or string literal (with "" escape).
        if ch == '"' {
            let mut s = String::new();
            let mut closed = false;
            i += 1;
            while i < chars.len() {
                let (_, c) = chars[i];
                if c == '"' {
                    if i + 1 < chars.len() && chars[i + 1].1 == '"' {
                        s.push('"');
                        i += 2;
                        continue;
                    }
                    closed = true;
                    i += 1;
                    break;
                }
                s.push(c);
                i += 1;
            }
            if !closed {
                return Err(ExprParseError::InvalidLiteral {
                    detail: "unterminated double-quoted literal".into(),
                });
            }
            tokens.push(Token {
                text: s,
                kind: TokenKind::DoubleQuoted,
            });
            continue;
        }

        // Number.
        if ch.is_ascii_digit()
            || (ch == '.' && i + 1 < chars.len() && chars[i + 1].1.is_ascii_digit())
        {
            let start_byte = chars[i].0;
            while i < chars.len() && (chars[i].1.is_ascii_digit() || chars[i].1 == '.') {
                i += 1;
            }
            // An exponent belongs to the number only when a digit follows it.
            if matches!(chars.get(i), Some((_, 'e' | 'E'))) {
                let sign = usize::from(matches!(chars.get(i + 1), Some((_, '+' | '-'))));
                let digits = i + 1 + sign;
                if chars.get(digits).is_some_and(|(_, c)| c.is_ascii_digit()) {
                    i = digits;
                    while i < chars.len() && chars[i].1.is_ascii_digit() {
                        i += 1;
                    }
                }
            }
            let end_byte = if i < chars.len() {
                chars[i].0
            } else {
                input.len()
            };
            tokens.push(Token {
                text: input[start_byte..end_byte].to_string(),
                kind: TokenKind::Number,
            });
            continue;
        }

        // Identifier or keyword (Unicode letters, digits, underscore).
        if ch.is_alphabetic() || ch == '_' {
            let start_byte = chars[i].0;
            while i < chars.len() && (chars[i].1.is_alphanumeric() || chars[i].1 == '_') {
                i += 1;
            }
            let end_byte = if i < chars.len() {
                chars[i].0
            } else {
                input.len()
            };
            tokens.push(Token {
                text: input[start_byte..end_byte].to_string(),
                kind: TokenKind::Ident,
            });
            continue;
        }

        // Non-ASCII characters in an unquoted context: skip gracefully.
        // This can happen with stray Unicode in expressions; previously this
        // caused a panic. We emit an error with the character for diagnostics.
        return Err(ExprParseError::UnexpectedToken {
            found: format!("'{ch}' (U+{:04X})", ch as u32),
            pos: i,
        });
    }

    Ok(tokens)
}

/// Parse a numeric token into an exact integer, exact decimal, or float.
///
/// Mirrors `nodedb-sql`'s literal routing:
/// - `i64` integers → `Value::Integer`.
/// - Numbers with an exponent (`e`/`E`) → `Value::Float`.
/// - Fractional numbers without an exponent → `Value::Decimal` when representable,
///   falling back to `Value::Float`.
/// - Digit-only integers past `i64::MAX` → exact `Value::Decimal` up to
///   `Decimal::MAX`, refusing larger values rather than rounding to `f64`.
pub(super) fn parse_number_literal(text: &str) -> Result<Value, ExprParseError> {
    if let Ok(i) = text.parse::<i64>() {
        return Ok(Value::Integer(i));
    }
    if text.contains('e') || text.contains('E') {
        return text
            .parse::<f64>()
            .map(Value::Float)
            .map_err(|_| ExprParseError::InvalidLiteral {
                detail: format!("invalid number: '{text}'"),
            });
    }
    if text.contains('.') {
        if let Ok(d) = rust_decimal::Decimal::from_str_exact(text) {
            return Ok(Value::Decimal(d));
        }
        return text
            .parse::<f64>()
            .map(Value::Float)
            .map_err(|_| ExprParseError::InvalidLiteral {
                detail: format!("invalid number: '{text}'"),
            });
    }
    if text.bytes().all(|b| b.is_ascii_digit()) {
        if let Ok(u) = text.parse::<u64>() {
            return Ok(Value::Decimal(rust_decimal::Decimal::from(u)));
        }
        return rust_decimal::Decimal::from_str_exact(text)
            .map(Value::Decimal)
            .map_err(|_| ExprParseError::InvalidLiteral {
                detail: format!("numeric literal out of range: '{text}'"),
            });
    }
    text.parse::<f64>()
        .map(Value::Float)
        .map_err(|_| ExprParseError::InvalidLiteral {
            detail: format!("invalid number: '{text}'"),
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ascii_expression() {
        let tokens = tokenize("price * (1 + tax_rate)").unwrap();
        assert_eq!(tokens.len(), 7);
    }

    #[test]
    fn cjk_string_literal() {
        let tokens = tokenize("'你好' || name").unwrap();
        assert_eq!(tokens.len(), 3);
        assert_eq!(tokens[0].kind, TokenKind::StringLit);
        assert_eq!(tokens[0].text, "你好");
    }

    #[test]
    fn emoji_string_literal() {
        let tokens = tokenize("'🎉' || tag").unwrap();
        assert_eq!(tokens.len(), 3);
        assert_eq!(tokens[0].text, "🎉");
    }

    #[test]
    fn two_char_op_after_multibyte_string() {
        // Previously panicked: &input[i..i+2] crossed a char boundary.
        let tokens = tokenize("'你' || x").unwrap();
        assert_eq!(tokens.len(), 3);
        assert_eq!(tokens[1].text, "||");
    }

    #[test]
    fn escaped_quote_in_string() {
        let tokens = tokenize("'it''s'").unwrap();
        assert_eq!(tokens.len(), 1);
        assert_eq!(tokens[0].text, "it's");
    }

    #[test]
    fn latin_diacritics_in_string() {
        let tokens = tokenize("'café'").unwrap();
        assert_eq!(tokens[0].text, "café");
    }

    #[test]
    fn comparison_after_cjk() {
        let tokens = tokenize("name != '禁止'").unwrap();
        assert_eq!(tokens.len(), 3);
        assert_eq!(tokens[1].text, "!=");
        assert_eq!(tokens[2].text, "禁止");
    }

    #[test]
    fn an_exponent_is_part_of_the_number() {
        for number in ["1e5", "1E-5", "2.5e+3", ".5e1"] {
            let tokens = tokenize(number).unwrap();
            assert_eq!(tokens.len(), 1, "{number}");
            assert_eq!(tokens[0].text, number);
            assert_eq!(tokens[0].kind, TokenKind::Number);
        }
        let texts =
            |s: &str| -> Vec<String> { tokenize(s).unwrap().into_iter().map(|t| t.text).collect() };
        assert_eq!(texts("1e-x"), ["1", "e", "-", "x"]);
        assert_eq!(texts("1e"), ["1", "e"]);
    }
}
