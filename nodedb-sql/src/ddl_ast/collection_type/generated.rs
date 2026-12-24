// SPDX-License-Identifier: Apache-2.0

//! The `GENERATED ALWAYS AS (expr)` clause of one column definition.
//!
//! A strict column and a schemaless field read the clause by one rule, so a
//! generated column computes the same expression on either engine.

use crate::error::SqlError;

use super::type_str::find_top_level_keyword_span;

/// A parsed generated-column clause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GeneratedClause {
    /// The expression, as the JSON of its `SqlExpr`.
    pub expr_json: String,
    /// The columns the expression reads.
    pub deps: Vec<String>,
}

/// The `GENERATED ALWAYS AS (expr)` or `GENERATED AS (expr)` clause of
/// `type_str`. `None` when the definition has no such clause. An expression
/// that does not parse is `SqlError::Parse`.
pub fn parse_generated_clause(type_str: &str) -> Result<Option<GeneratedClause>, SqlError> {
    let Some((_, gen_end)) = ["GENERATED ALWAYS AS", "GENERATED AS"]
        .into_iter()
        .find_map(|keyword| find_top_level_keyword_span(type_str, keyword))
    else {
        return Ok(None);
    };
    let after_gen = type_str.get(gen_end..).unwrap_or("").trim();
    let malformed = || SqlError::Parse {
        detail: format!("GENERATED requires a parenthesized expression, got '{after_gen}'"),
    };
    if !after_gen.starts_with('(') {
        return Err(malformed());
    }
    let Some(close) = closing_paren(after_gen) else {
        return Err(malformed());
    };
    let expr_text = &after_gen[1..close];
    if expr_text.trim().is_empty() {
        return Err(malformed());
    }
    let (parsed, deps) =
        nodedb_query::expr_parse::parse_generated_expr(expr_text).map_err(|e| SqlError::Parse {
            detail: format!("invalid GENERATED expression: {e}"),
        })?;
    let expr_json = sonic_rs::to_string(&parsed).map_err(|e| SqlError::Parse {
        detail: format!("GENERATED expression does not serialize: {e}"),
    })?;
    Ok(Some(GeneratedClause { expr_json, deps }))
}

/// Byte offset of the `)` that closes the `(` `text` starts with. A
/// parenthesis inside a quoted string or identifier does not count, and a
/// doubled quote stays inside its quotes. `None` when it never closes.
fn closing_paren(text: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == q {
                if bytes.get(i + 1) == Some(&q) {
                    i += 2;
                    continue;
                }
                quote = None;
            }
        } else {
            match b {
                b'\'' | b'"' => quote = Some(b),
                b'(' => depth += 1,
                b')' => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 {
                        return Some(i);
                    }
                }
                _ => {}
            }
        }
        i += 1;
    }
    None
}

/// Collect every function name invoked anywhere inside a parsed generated-column
/// expression.
pub fn collect_function_calls(expr: &nodedb_query::expr::SqlExpr, out: &mut Vec<String>) {
    use nodedb_query::expr::SqlExpr;
    match expr {
        SqlExpr::Column(_)
        | SqlExpr::Literal(_)
        | SqlExpr::OldColumn(_)
        | SqlExpr::ExcludedColumn(_) => {}
        SqlExpr::BinaryOp { left, right, .. }
        | SqlExpr::NullIf(left, right)
        | SqlExpr::QuantifiedCompare { left, right, .. } => {
            collect_function_calls(left, out);
            collect_function_calls(right, out);
        }
        SqlExpr::Negate(inner)
        | SqlExpr::Cast { expr: inner, .. }
        | SqlExpr::IsNull { expr: inner, .. } => {
            collect_function_calls(inner, out);
        }
        SqlExpr::Function { name, args } => {
            out.push(name.clone());
            for arg in args {
                collect_function_calls(arg, out);
            }
        }
        SqlExpr::Case {
            operand,
            when_thens,
            else_expr,
        } => {
            if let Some(op) = operand {
                collect_function_calls(op, out);
            }
            for (cond, val) in when_thens {
                collect_function_calls(cond, out);
                collect_function_calls(val, out);
            }
            if let Some(el) = else_expr {
                collect_function_calls(el, out);
            }
        }
        SqlExpr::Coalesce(exprs) => {
            for e in exprs {
                collect_function_calls(e, out);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_generated_clause_reads_its_expression_and_dependencies() {
        let clause = parse_generated_clause("INT GENERATED ALWAYS AS (n * 2)")
            .expect("parses")
            .expect("a clause");
        assert_eq!(clause.deps, vec!["n".to_string()]);
        assert!(
            parse_generated_clause("INT NOT NULL")
                .expect("parses")
                .is_none()
        );
        assert!(parse_generated_clause("INT GENERATED ALWAYS AS (n +)").is_err());
    }

    #[test]
    fn a_parenthesis_inside_a_string_literal_does_not_count() {
        for (type_str, literal) in [
            ("TEXT GENERATED ALWAYS AS (concat(a, '('))", "("),
            ("TEXT GENERATED ALWAYS AS (concat(a, ')'))", ")"),
            (
                "TEXT GENERATED ALWAYS AS (concat(a, 'it''s )')) NOT NULL",
                "it's )",
            ),
        ] {
            let clause = parse_generated_clause(type_str)
                .unwrap_or_else(|e| panic!("{type_str}: {e:?}"))
                .expect("a clause");
            assert_eq!(clause.deps, vec!["a".to_string()], "{type_str}");
            assert!(clause.expr_json.contains(literal), "{type_str}");
        }
    }

    #[test]
    fn a_malformed_parenthesis_is_a_parse_error() {
        for type_str in [
            "INT GENERATED ALWAYS AS n * 2",
            "INT GENERATED ALWAYS AS (n * 2",
            "INT GENERATED ALWAYS AS ()",
            "INT GENERATED ALWAYS AS ( )",
            "TEXT GENERATED ALWAYS AS (concat(a, '))",
            "TEXT GENERATED ALWAYS AS (concat(a, ')')",
        ] {
            assert!(
                matches!(
                    parse_generated_clause(type_str),
                    Err(SqlError::Parse { .. })
                ),
                "{type_str} must be a parse error"
            );
        }
    }
}
