// SPDX-License-Identifier: Apache-2.0

//! Tiny hand-written tokenizer for array DDL/DML.
//!
//! Scope is limited to the four `ARRAY` statements — identifiers,
//! integer/float literals, single-quoted strings, parentheses, brackets,
//! commas, dots, double-dots, and a handful of keywords. Keywords are
//! left as `Ident` tokens; the parser handles them case-insensitively.

use crate::error::SqlError;

#[derive(Debug, Clone, PartialEq)]
pub enum Tok {
    Ident(String),
    Int(i64),
    Float(f64),
    Str(String),
    LParen,
    RParen,
    LBracket,
    RBracket,
    Comma,
    DotDot,
    /// `=` — used by `WITH (prefix_bits = N)`.
    Eq,
    /// `NULL` literal — kept distinct from `Ident` so insert parsing is
    /// unambiguous about a bare `NULL` value vs an identifier value.
    Null,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Token {
    pub tok: Tok,
    /// Byte offset into the source string — used for error messages.
    pub pos: usize,
}

/// Tokenize a SQL slice. Returns `Vec<Token>` on success; any unexpected
/// character produces `SqlError::Parse`.
pub fn tokenize(src: &str) -> Result<Vec<Token>, SqlError> {
    let bytes = src.as_bytes();
    let mut out = Vec::with_capacity(src.len() / 4);
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        // Whitespace.
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        // Single-line comment `-- ...`.
        if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // Punctuation.
        match b {
            b'(' => {
                out.push(Token {
                    tok: Tok::LParen,
                    pos: i,
                });
                i += 1;
                continue;
            }
            b')' => {
                out.push(Token {
                    tok: Tok::RParen,
                    pos: i,
                });
                i += 1;
                continue;
            }
            b'[' => {
                out.push(Token {
                    tok: Tok::LBracket,
                    pos: i,
                });
                i += 1;
                continue;
            }
            b']' => {
                out.push(Token {
                    tok: Tok::RBracket,
                    pos: i,
                });
                i += 1;
                continue;
            }
            b',' => {
                out.push(Token {
                    tok: Tok::Comma,
                    pos: i,
                });
                i += 1;
                continue;
            }
            b'.' if i + 1 < bytes.len() && bytes[i + 1] == b'.' => {
                out.push(Token {
                    tok: Tok::DotDot,
                    pos: i,
                });
                i += 2;
                continue;
            }
            b'=' => {
                out.push(Token {
                    tok: Tok::Eq,
                    pos: i,
                });
                i += 1;
                continue;
            }
            _ => {}
        }
        // Single-quoted string.
        if b == b'\'' {
            let start = i + 1;
            let mut j = start;
            let mut s = String::new();
            // `'` is ASCII, so each cut around it is a char boundary.
            let mut copied = start;
            while j < bytes.len() {
                if bytes[j] == b'\'' {
                    // Doubled `''` → literal single quote.
                    if j + 1 < bytes.len() && bytes[j + 1] == b'\'' {
                        s.push_str(&src[copied..=j]);
                        j += 2;
                        copied = j;
                        continue;
                    }
                    break;
                }
                j += 1;
            }
            if j >= bytes.len() {
                return Err(SqlError::Parse {
                    detail: format!("unterminated string literal at offset {i}"),
                });
            }
            s.push_str(&src[copied..j]);
            out.push(Token {
                tok: Tok::Str(s),
                pos: i,
            });
            i = j + 1;
            continue;
        }
        // Number (int or float, with optional leading `-`).
        if b.is_ascii_digit() || (b == b'-' && i + 1 < bytes.len() && bytes[i + 1].is_ascii_digit())
        {
            let start = i;
            let mut j = i;
            if bytes[j] == b'-' {
                j += 1;
            }
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                j += 1;
            }
            // Fraction? Require a digit after the dot — `..` is a range token.
            let has_fraction = j + 1 < bytes.len()
                && bytes[j] == b'.'
                && bytes[j + 1] != b'.'
                && bytes[j + 1].is_ascii_digit();
            if has_fraction {
                j += 1;
                while j < bytes.len() && bytes[j].is_ascii_digit() {
                    j += 1;
                }
            }
            // Exponent? `e` or `E`, an optional sign, then at least one digit.
            let exponent_digits_at = exponent_digits_start(bytes, j);
            if let Some(digits_at) = exponent_digits_at {
                j = digits_at;
                while j < bytes.len() && bytes[j].is_ascii_digit() {
                    j += 1;
                }
            }
            if has_fraction || exponent_digits_at.is_some() {
                let txt = &src[start..j];
                let f: f64 = txt.parse().map_err(|_| SqlError::Parse {
                    detail: format!("invalid float literal '{txt}'"),
                })?;
                out.push(Token {
                    tok: Tok::Float(f),
                    pos: start,
                });
            } else {
                let txt = &src[start..j];
                let n: i64 = txt.parse().map_err(|_| SqlError::Parse {
                    detail: format!("invalid integer literal '{txt}'"),
                })?;
                out.push(Token {
                    tok: Tok::Int(n),
                    pos: start,
                });
            }
            i = j;
            continue;
        }
        // Identifier — letters / digits / underscore. Identifiers may
        // start with `_` or letter.
        if b == b'_' || b.is_ascii_alphabetic() {
            let start = i;
            let mut j = i;
            while j < bytes.len() && (bytes[j] == b'_' || bytes[j].is_ascii_alphanumeric()) {
                j += 1;
            }
            let txt = &src[start..j];
            if txt.eq_ignore_ascii_case("NULL") {
                out.push(Token {
                    tok: Tok::Null,
                    pos: start,
                });
            } else {
                out.push(Token {
                    tok: Tok::Ident(txt.to_string()),
                    pos: start,
                });
            }
            i = j;
            continue;
        }
        return Err(SqlError::Parse {
            detail: format!("unexpected character '{}' at offset {i}", b as char),
        });
    }
    Ok(out)
}

/// Offset of the first exponent digit when an exponent starts at `at`.
///
/// An exponent is `e` or `E`, an optional `+` or `-`, then a digit.
fn exponent_digits_start(bytes: &[u8], at: usize) -> Option<usize> {
    if !matches!(bytes.get(at), Some(b'e' | b'E')) {
        return None;
    }
    let digits_at = match bytes.get(at + 1) {
        Some(b'+' | b'-') => at + 2,
        _ => at + 1,
    };
    bytes
        .get(digits_at)
        .is_some_and(u8::is_ascii_digit)
        .then_some(digits_at)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokenize_simple() {
        let toks = tokenize("CREATE ARRAY a (1, 2.5, 'x')").unwrap();
        assert!(matches!(toks[0].tok, Tok::Ident(ref s) if s == "CREATE"));
        assert!(matches!(toks[1].tok, Tok::Ident(ref s) if s == "ARRAY"));
        assert!(matches!(toks[3].tok, Tok::LParen));
        assert!(matches!(toks[4].tok, Tok::Int(1)));
        assert!(matches!(toks[6].tok, Tok::Float(f) if (f - 2.5).abs() < 1e-9));
        assert!(matches!(toks[8].tok, Tok::Str(ref s) if s == "x"));
    }

    #[test]
    fn tokenize_non_ascii_string_keeps_its_characters() {
        let toks = tokenize("'café' 'İ ''ﬀ'' 水'").unwrap();
        assert_eq!(toks[0].tok, Tok::Str("café".into()));
        assert_eq!(toks[1].tok, Tok::Str("İ 'ﬀ' 水".into()));
    }

    #[test]
    fn tokenize_dotdot_range() {
        let toks = tokenize("[0..23]").unwrap();
        assert!(matches!(toks[1].tok, Tok::Int(0)));
        assert!(matches!(toks[2].tok, Tok::DotDot));
        assert!(matches!(toks[3].tok, Tok::Int(23)));
    }

    #[test]
    fn tokenize_negative() {
        let toks = tokenize("-7").unwrap();
        assert!(matches!(toks[0].tok, Tok::Int(-7)));
    }

    fn single_float(src: &str) -> f64 {
        let toks = tokenize(src).unwrap();
        assert_eq!(toks.len(), 1, "{src}: {toks:?}");
        match toks[0].tok {
            Tok::Float(f) => f,
            ref other => panic!("{src}: expected float, got {other:?}"),
        }
    }

    #[test]
    fn tokenize_exponent_floats() {
        assert_eq!(single_float("8.983152841195214e-05"), 8.983152841195214e-05);
        assert_eq!(single_float("1E3"), 1000.0);
        assert_eq!(single_float("-2.5e+2"), -250.0);
        assert_eq!(single_float("6e0"), 6.0);
        assert_eq!(single_float("-1.5E-3"), -0.0015);
    }

    #[test]
    fn exponent_without_digits_is_not_consumed() {
        // `2e` is an integer then an identifier.
        let toks = tokenize("2e").unwrap();
        assert!(matches!(toks[0].tok, Tok::Int(2)));
        assert!(matches!(toks[1].tok, Tok::Ident(ref s) if s == "e"));
        let toks = tokenize("2e+").unwrap_err();
        assert!(matches!(toks, SqlError::Parse { .. }));
    }

    #[test]
    fn range_with_exponent_bounds() {
        let toks = tokenize("[0..1e3]").unwrap();
        assert!(matches!(toks[1].tok, Tok::Int(0)));
        assert!(matches!(toks[2].tok, Tok::DotDot));
        assert!(matches!(toks[3].tok, Tok::Float(f) if f == 1000.0));
    }
}
