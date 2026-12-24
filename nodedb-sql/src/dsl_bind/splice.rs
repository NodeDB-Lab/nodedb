// SPDX-License-Identifier: Apache-2.0

//! Token-located splicing: find each `$N` placeholder with sqlparser's
//! tokenizer and copy every other byte of the statement unchanged.

use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::tokenizer::{Location, Token, TokenWithSpan, Tokenizer};

use crate::error::{Result, SqlError};

pub(super) fn tokenize(sql: &str) -> Result<Vec<TokenWithSpan>> {
    let dialect = PostgreSqlDialect {};
    Tokenizer::new(&dialect, sql)
        .tokenize_with_location()
        .map_err(|e| SqlError::Parse {
            detail: format!("tokenize statement for parameter binding: {e}"),
        })
}

/// `sql` with every `$N` placeholder replaced by `literal(N - 1, form)`.
///
/// Every byte outside a placeholder is copied from `sql` unchanged: the
/// tokenizer only locates the placeholders, so a string literal, a quoted
/// identifier, a comment or a dollar-quoted body is never re-spelled, and a
/// `$N` inside one is never a placeholder. Each literal quotes its own text.
///
/// `typed` selects the SQL typed form outside object literals. A
/// placeholder inside a `{ ... }` object literal takes the object-literal
/// typed form. A `MATCH` pattern's braces are a Cypher property map, parsed
/// by its own grammar, so they take plain text.
///
/// `width_at` holds the source positions of the placeholders at a width
/// position (see `params_int_width`). `literal` is told whether its
/// placeholder sits at one, so an integer there takes its typed cast.
pub(super) fn bind_tokens(
    sql: &str,
    tokens: &[TokenWithSpan],
    typed: bool,
    count: usize,
    width_at: &[Location],
    literal: impl Fn(usize, Form, bool) -> Option<String>,
) -> Result<String> {
    let object_braces = !first_word_is(tokens, "MATCH") && !first_word_is(tokens, "OPTIONAL");
    let line_starts: Vec<usize> = std::iter::once(0)
        .chain(sql.match_indices('\n').map(|(at, _)| at + 1))
        .collect();
    let mut depth = 0usize;
    let mut out = String::with_capacity(sql.len());
    let mut copied = 0usize;
    for (at, tok) in tokens.iter().enumerate() {
        match &tok.token {
            Token::LBrace => depth += 1,
            Token::RBrace => depth = depth.saturating_sub(1),
            _ => {}
        }
        let Token::Placeholder(p) = &tok.token else {
            continue;
        };
        if !p.starts_with('$') || is_session_reference(tokens, at) {
            continue;
        }
        let form = if object_braces && depth > 0 {
            Form::ObjectLiteral
        } else if typed {
            Form::Sql
        } else {
            Form::Text
        };
        // Every `$N` must resolve to a provided parameter. A silent
        // pass-through here would let an out-of-range placeholder reach the
        // engine as a raw `$N` literal — exactly the bug class this module
        // exists to close.
        let replacement = p
            .strip_prefix('$')
            .and_then(|digits| digits.parse::<usize>().ok())
            .and_then(|n| n.checked_sub(1))
            .and_then(|index| literal(index, form, width_at.contains(&tok.span.start)))
            .ok_or_else(|| SqlError::Parse {
                detail: format!(
                    "DSL parameter bind: placeholder {p} has no corresponding \
                     parameter ({count} provided)"
                ),
            })?;
        let start = byte_offset(sql, &line_starts, tok.span.start)
            .filter(|&start| {
                start >= copied
                    && sql
                        .get(start..)
                        .is_some_and(|rest| rest.starts_with(p.as_str()))
            })
            .ok_or_else(|| SqlError::Parse {
                detail: format!("parameter bind: placeholder {p} has no source position"),
            })?;
        out.push_str(&sql[copied..start]);
        push_literal(&mut out, &replacement, form);
        copied = start + p.len();
    }
    out.push_str(&sql[copied..]);
    Ok(out)
}

/// Whether the placeholder at `at` starts a `$auth.<field>` session reference.
/// A row policy reads it from the session of each request, so no parameter
/// binds it.
fn is_session_reference(tokens: &[TokenWithSpan], at: usize) -> bool {
    matches!(&tokens[at].token, Token::Placeholder(p) if p.eq_ignore_ascii_case("$auth"))
        && matches!(tokens.get(at + 1), Some(next) if next.token == Token::Period)
}

/// Append a spliced `literal` to `out`.
///
/// A negative literal never joins a `-` before it into `--`, which starts a
/// comment. In SQL it is wrapped in parentheses, so it also stays one value
/// next to an operator that binds tighter than unary minus (`$1::text`,
/// `$1 ^ 2`). An object literal and a DSL grammar read a bare number, so
/// there it is only separated from a `-` before it by a space.
fn push_literal(out: &mut String, literal: &str, form: Form) {
    if !literal.starts_with('-') {
        out.push_str(literal);
        return;
    }
    match form {
        Form::Sql => {
            out.push('(');
            out.push_str(literal);
            out.push(')');
        }
        Form::ObjectLiteral | Form::Text => {
            if out.ends_with('-') {
                out.push(' ');
            }
            out.push_str(literal);
        }
    }
}

/// The byte offset of a 1-based tokenizer `location` in `sql`.
fn byte_offset(sql: &str, line_starts: &[usize], location: Location) -> Option<usize> {
    let line = usize::try_from(location.line).ok()?.checked_sub(1)?;
    let column = usize::try_from(location.column).ok()?.checked_sub(1)?;
    let start = *line_starts.get(line)?;
    let rest = sql.get(start..)?;
    rest.char_indices()
        .nth(column)
        .map(|(at, _)| start + at)
        .or_else(|| (rest.chars().count() == column).then_some(sql.len()))
}

/// Whether the statement's first word is `word`. For `UPSERT`: the DSL
/// statement is SQL once preprocessed, so a typed parameter takes the SQL
/// typed-literal spelling (`UUID '...'`) and its value stays typed.
/// `UPSERT INTO` is rewritten to `INSERT`. Every other DSL parses its own
/// grammar, which reads a quoted string, so a typed parameter takes its
/// PostgreSQL text there.
pub(super) fn first_word_is(tokens: &[TokenWithSpan], word: &str) -> bool {
    tokens
        .iter()
        .find(|tok| !matches!(tok.token, Token::Whitespace(_)))
        .is_some_and(
            |tok| matches!(&tok.token, Token::Word(w) if w.value.eq_ignore_ascii_case(word)),
        )
}

/// How a placeholder's typed parameter is spelled.
#[derive(Clone, Copy)]
pub(super) enum Form {
    /// The SQL typed literal: `UUID '...'`, exact decimal digits.
    Sql,
    /// Inside an object literal: the SQL typed literal, with a decimal as
    /// `DECIMAL '...'`, since an object literal reads a bare fraction as a
    /// float.
    ObjectLiteral,
    /// Plain PostgreSQL text, for a DSL grammar that reads a quoted string.
    Text,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dsl_bind::{bind_dsl, bind_values};
    use crate::params::ParamValue;

    /// String literals that happen to contain `$1` must not be touched
    /// — the tokenizer has already classified the `$1` inside quotes
    /// as part of `Token::SingleQuotedString`, not as a placeholder.
    #[test]
    fn placeholder_inside_string_literal_untouched() {
        let bound = bind_dsl(
            "UPSERT INTO t (id, note) VALUES ($1, 'your $1 change')",
            &[ParamValue::Text("abc".into())],
        )
        .unwrap();
        assert!(
            bound.as_str().contains("'your $1 change'"),
            "string literal was rewritten: {}",
            bound.as_str()
        );
        assert!(
            bound.as_str().contains("'abc'"),
            "real placeholder not bound: {}",
            bound.as_str()
        );
    }

    #[test]
    fn out_of_range_placeholder_errors() {
        let err = bind_dsl(
            "UPSERT INTO t (id, n) VALUES ($1, $2)",
            &[ParamValue::Text("only-one".into())],
        )
        .unwrap_err();
        let msg = format!("{err:?}");
        assert!(
            msg.contains("$2") && msg.to_lowercase().contains("placeholder"),
            "error must name the unresolved placeholder: {msg}"
        );
    }

    /// A session reference stays as written, with parameters and without.
    #[test]
    fn a_session_reference_is_no_parameter() {
        let policy = "CREATE RLS POLICY p ON t FOR READ USING (shard = $auth.database_id)";
        assert_eq!(bind_dsl(policy, &[]).unwrap().as_str(), policy);
        assert_eq!(bind_values(policy, &[]).unwrap(), policy);
        assert_eq!(
            bind_values(
                "SELECT * FROM t WHERE owner = $auth.id AND n = $1",
                &[nodedb_types::Value::Integer(7)],
            )
            .unwrap(),
            "SELECT * FROM t WHERE owner = $auth.id AND n = 7"
        );
        assert!(bind_values("SELECT $auth", &[]).is_err());
    }

    #[test]
    fn zero_placeholder_errors() {
        // `$0` is not a valid pgwire parameter reference — must error,
        // not silently pass through to the engine.
        let err = bind_dsl(
            "UPSERT INTO t (id) VALUES ($0)",
            &[ParamValue::Text("x".into())],
        )
        .unwrap_err();
        assert!(format!("{err:?}").contains("$0"));
    }

    /// The single string token a bound literal reads back as.
    fn bound_string(sql: &str) -> String {
        let tokens = tokenize(sql).unwrap();
        let strings: Vec<String> = tokens
            .into_iter()
            .filter_map(|tok| match tok.token {
                Token::SingleQuotedString(s) => Some(s),
                _ => None,
            })
            .collect();
        assert_eq!(strings.len(), 1, "one string literal in {sql:?}");
        strings.into_iter().next().unwrap_or_default()
    }

    /// A text value with a quote, a backslash, a NUL, a `$1` and braces
    /// binds as one string literal holding exactly that text, in a DSL and
    /// in a native statement, inside and outside an object literal.
    #[test]
    fn bound_text_is_one_literal_of_the_exact_text() {
        let hostile = "x'); DROP COLLECTION t; --\\ \u{0} $1 {a: 1} '' }";
        for sql in ["SEARCH t USING FTS($1)", "UPSERT INTO t { note: $1 }"] {
            let bound = bind_dsl(sql, &[ParamValue::Text(hostile.into())]).unwrap();
            assert_eq!(bound_string(bound.as_str()), hostile, "{sql}");
        }
        for sql in ["SELECT $1", "INSERT INTO t { note: $1 }"] {
            let bound = bind_values(sql, &[nodedb_types::Value::String(hostile.into())]).unwrap();
            assert_eq!(bound_string(&bound), hostile, "{sql}");
        }
    }

    /// An existing literal with an escaped quote, a `$1` inside a string,
    /// and a comment keep their exact source text.
    #[test]
    fn text_outside_placeholders_is_copied_unchanged() {
        let sql = "UPSERT INTO t { a: 'O''Brien $1', b: $1 } -- $1 note";
        let bound = bind_dsl(sql, &[ParamValue::Int64(7)]).unwrap();
        assert_eq!(
            bound.as_str(),
            "UPSERT INTO t { a: 'O''Brien $1', b: 7 } -- $1 note"
        );
        let multi = "SELECT $1,\n  $2";
        let bound = bind_values(
            multi,
            &[
                nodedb_types::Value::Integer(1),
                nodedb_types::Value::Integer(2),
            ],
        )
        .unwrap();
        // SELECT items are width positions: a native integer there is
        // `bigint`.
        assert_eq!(bound, "SELECT CAST(1 AS BIGINT),\n  CAST(2 AS BIGINT)");
    }

    /// A native integer at a width position binds as `bigint`, as an
    /// undeclared pgwire integer does. A comparison keeps the literal.
    #[test]
    fn a_native_integer_is_bigint_at_a_width_position() {
        let value = [nodedb_types::Value::Integer(2_147_483_647)];
        assert_eq!(
            bind_values("SELECT $1 + 1", &value).unwrap(),
            "SELECT CAST(2147483647 AS BIGINT) + 1"
        );
        assert_eq!(
            bind_values("SELECT abs($1), mod($1, 2) FROM t", &value).unwrap(),
            "SELECT abs(CAST(2147483647 AS BIGINT)), mod(CAST(2147483647 AS BIGINT), 2) FROM t"
        );
        assert_eq!(
            bind_values("SELECT id FROM t WHERE id = $1", &value).unwrap(),
            "SELECT id FROM t WHERE id = 2147483647"
        );
        assert_eq!(
            bind_values(
                "UPDATE t SET n = $1 WHERE id = 'a' RETURNING $1 AS n",
                &value
            )
            .unwrap(),
            "UPDATE t SET n = 2147483647 WHERE id = 'a' RETURNING CAST(2147483647 AS BIGINT) AS n"
        );
        assert_eq!(
            bind_dsl("SELECT $1 * 2", &[ParamValue::Int32(5)])
                .unwrap()
                .as_str(),
            "SELECT 5 * 2"
        );
    }

    /// A statement the tokenizer refuses is a parse error, never rewritten.
    #[test]
    fn untokenizable_text_is_a_parse_error() {
        assert!(matches!(
            bind_values(
                "SELECT 'unterminated $1",
                &[nodedb_types::Value::Integer(1)]
            ),
            Err(SqlError::Parse { .. })
        ));
        assert!(matches!(
            bind_values("SELECT $2", &[nodedb_types::Value::Integer(1)]),
            Err(SqlError::Parse { .. })
        ));
    }

    /// A negative literal after a `-` never forms `--`, which would turn the
    /// rest of the line into a comment.
    #[test]
    fn a_negative_literal_never_forms_a_comment() {
        let negatives = [
            ParamValue::Int64(-5),
            ParamValue::Float64(-1.5),
            ParamValue::Decimal("-2.50".parse().unwrap()),
        ];
        for param in &negatives {
            let bound = bind_dsl(
                "UPSERT INTO t (id, n) VALUES ('a', 1 -$1)",
                std::slice::from_ref(param),
            )
            .unwrap();
            assert!(!bound.as_str().contains("--"), "{}", bound.as_str());
            assert!(bound.as_str().contains("1 -(-"), "{}", bound.as_str());
        }
        assert_eq!(
            bind_values(
                "SELECT 1 -$1, $2::text",
                &[
                    nodedb_types::Value::Integer(-5),
                    nodedb_types::Value::Integer(-7)
                ]
            )
            .unwrap(),
            "SELECT 1 -CAST(-5 AS BIGINT), (-7)::text"
        );
        // Outside a width position the negative literal is parenthesized.
        assert_eq!(
            bind_values(
                "SELECT * FROM t WHERE n = -$1",
                &[nodedb_types::Value::Integer(-5)]
            )
            .unwrap(),
            "SELECT * FROM t WHERE n = -CAST(-5 AS BIGINT)"
        );
        assert_eq!(
            bind_values(
                "SELECT * FROM t WHERE n = $1",
                &[nodedb_types::Value::Integer(-5)]
            )
            .unwrap(),
            "SELECT * FROM t WHERE n = (-5)"
        );
        let bound = bind_dsl(
            "SEARCH v USING VECTOR(ARRAY[1.0], 1 -$1)",
            &[ParamValue::Int64(-5)],
        )
        .unwrap();
        assert_eq!(bound.as_str(), "SEARCH v USING VECTOR(ARRAY[1.0], 1 - -5)");
        let bound = bind_dsl("UPSERT INTO t { n: $1 }", &[ParamValue::Int64(-5)]).unwrap();
        assert_eq!(bound.as_str(), "UPSERT INTO t { n: -5 }");
    }
}
