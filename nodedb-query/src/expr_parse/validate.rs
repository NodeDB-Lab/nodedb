// SPDX-License-Identifier: Apache-2.0

//! Checks on a parsed expression: determinism, and the columns it reads.

use super::error::ExprParseError;
use crate::expr::SqlExpr;

const NON_DETERMINISTIC: &[&str] = &[
    "now",
    "current_timestamp",
    "localtimestamp",
    "current_date",
    "current_time",
    "localtime",
    "random",
    "nextval",
    "currval",
    "setval",
    "uuid",
    "uuid_v4",
    "uuid_v7",
    "gen_random_uuid",
    "ulid",
    "cuid2",
    "nanoid",
    "current_user",
    "current_role",
    "user",
    "session_user",
    "current_catalog",
    "current_database",
    "pg_client_encoding",
    "pg_backend_pid",
];

pub(super) fn validate_deterministic(expr: &SqlExpr) -> Result<(), ExprParseError> {
    match expr {
        SqlExpr::Function { name, args } => {
            if NON_DETERMINISTIC.contains(&name.as_str()) {
                return Err(ExprParseError::InvalidLiteral {
                    detail: format!(
                        "non-deterministic function '{name}()' is not allowed in this expression"
                    ),
                });
            }
            for arg in args {
                validate_deterministic(arg)?;
            }
            Ok(())
        }
        SqlExpr::BinaryOp { left, right, .. } => {
            validate_deterministic(left)?;
            validate_deterministic(right)
        }
        SqlExpr::Negate(inner) => validate_deterministic(inner),
        SqlExpr::Coalesce(args) => {
            for arg in args {
                validate_deterministic(arg)?;
            }
            Ok(())
        }
        SqlExpr::Case {
            operand,
            when_thens,
            else_expr,
        } => {
            if let Some(op) = operand {
                validate_deterministic(op)?;
            }
            for (cond, then) in when_thens {
                validate_deterministic(cond)?;
                validate_deterministic(then)?;
            }
            if let Some(e) = else_expr {
                validate_deterministic(e)?;
            }
            Ok(())
        }
        SqlExpr::Cast { expr, .. } => validate_deterministic(expr),
        SqlExpr::NullIf(a, b) => {
            validate_deterministic(a)?;
            validate_deterministic(b)
        }
        SqlExpr::IsNull { expr, .. } => validate_deterministic(expr),
        SqlExpr::QuantifiedCompare { left, right, .. } => {
            validate_deterministic(left)?;
            validate_deterministic(right)
        }
        SqlExpr::Column(_)
        | SqlExpr::Literal(_)
        | SqlExpr::OldColumn(_)
        | SqlExpr::ExcludedColumn(_) => Ok(()),
    }
}

/// The columns `expr` reads, each once, in first-seen order.
pub fn referenced_columns(expr: &SqlExpr) -> Vec<String> {
    let mut deps = Vec::new();
    collect_columns(expr, &mut deps);
    let mut seen = Vec::with_capacity(deps.len());
    for column in deps {
        if !seen.contains(&column) {
            seen.push(column);
        }
    }
    seen
}

pub(super) fn collect_columns(expr: &SqlExpr, deps: &mut Vec<String>) {
    match expr {
        SqlExpr::Column(name) => deps.push(name.clone()),
        SqlExpr::BinaryOp { left, right, .. } => {
            collect_columns(left, deps);
            collect_columns(right, deps);
        }
        SqlExpr::Negate(inner) => collect_columns(inner, deps),
        SqlExpr::Function { args, .. } => {
            for arg in args {
                collect_columns(arg, deps);
            }
        }
        SqlExpr::Coalesce(args) => {
            for arg in args {
                collect_columns(arg, deps);
            }
        }
        SqlExpr::Case {
            operand,
            when_thens,
            else_expr,
        } => {
            if let Some(op) = operand {
                collect_columns(op, deps);
            }
            for (cond, then) in when_thens {
                collect_columns(cond, deps);
                collect_columns(then, deps);
            }
            if let Some(e) = else_expr {
                collect_columns(e, deps);
            }
        }
        SqlExpr::Cast { expr, .. } => collect_columns(expr, deps),
        SqlExpr::NullIf(a, b) => {
            collect_columns(a, deps);
            collect_columns(b, deps);
        }
        SqlExpr::IsNull { expr, .. } => collect_columns(expr, deps),
        SqlExpr::QuantifiedCompare { left, right, .. } => {
            collect_columns(left, deps);
            collect_columns(right, deps);
        }
        SqlExpr::Literal(_) | SqlExpr::OldColumn(_) | SqlExpr::ExcludedColumn(_) => {}
    }
}

#[cfg(test)]
mod tests {
    use super::super::parse_generated_expr;
    use super::*;

    #[test]
    fn rejects_volatile_datetime_and_sequence_functions() {
        for expr in [
            "localtimestamp()",
            "LOCALTIMESTAMP()",
            "current_date()",
            "CURRENT_DATE()",
            "current_time()",
            "CURRENT_TIME()",
            "localtime()",
            "LOCALTIME()",
            "CONCAT(current_date(), '')",
            "currval('s')",
            "CURRVAL('s')",
            "setval('s', 1)",
            "SETVAL('s', 1)",
            "current_user()",
            "session_user()",
            "current_database()",
            "lower(current_user())",
            "pg_client_encoding()",
        ] {
            let err = parse_generated_expr(expr)
                .expect_err(&format!("{expr} must be rejected as non-deterministic"));
            assert!(
                matches!(err, ExprParseError::InvalidLiteral { .. }),
                "expected InvalidLiteral for {expr}, got {err:?}"
            );
        }
    }

    #[test]
    fn accepts_deterministic_calls_and_keyword_column_names() {
        let (_, deps) = parse_generated_expr("date_trunc('day', ts)")
            .expect("deterministic function must parse");
        assert_eq!(deps, vec!["ts"]);

        let (_, col_deps) = parse_generated_expr("lower(current_date)")
            .expect("bare identifier column name must parse");
        assert_eq!(col_deps, vec!["current_date"]);
    }

    #[test]
    fn transition_expr_rejects_non_deterministic_functions() {
        for expr in [
            "NEW.due > now()",
            "NEW.id != uuid_v4()",
            "NEW.actor = current_user()",
            "OLD.status != 'draft' OR NEW.ts > CURRENT_TIMESTAMP()",
        ] {
            let err = super::super::parse_transition_expr(expr)
                .expect_err(&format!("{expr} must be rejected as non-deterministic"));
            assert!(
                matches!(err, ExprParseError::InvalidLiteral { .. }),
                "expected InvalidLiteral for {expr}, got {err:?}"
            );
        }
    }
}
