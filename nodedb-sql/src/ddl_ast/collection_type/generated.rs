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
    if !after_gen.starts_with('(') {
        return Ok(None);
    }
    let mut depth = 0usize;
    let mut end = 0usize;
    for (i, ch) in after_gen.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    end = i;
                    break;
                }
            }
            _ => {}
        }
    }
    if end <= 1 {
        return Ok(None);
    }
    let expr_text = after_gen
        .strip_prefix('(')
        .and_then(|body| end.checked_sub(1).and_then(|last| body.get(..last)))
        .unwrap_or("");
    let (parsed, deps) =
        nodedb_query::expr_parse::parse_generated_expr(expr_text).map_err(|e| SqlError::Parse {
            detail: format!("invalid GENERATED expression: {e}"),
        })?;
    let expr_json = sonic_rs::to_string(&parsed).map_err(|e| SqlError::Parse {
        detail: format!("GENERATED expression does not serialize: {e}"),
    })?;
    Ok(Some(GeneratedClause { expr_json, deps }))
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
}
