// SPDX-License-Identifier: BUSL-1.1

//! Compiled table-level `CHECK` constraints, parsed once at collection
//! registration so every Data Plane write evaluates them with no SQL re-parse.

use nodedb_crs::CrsContext;
use nodedb_physical::physical_plan::CheckConstraintWire;
use nodedb_query::expr::{BinaryOp, RowLookup, SqlExpr, eval_quantified_compare};
use nodedb_query::{Edge, Truth};
use nodedb_types::Value;

use super::subquery::CheckSubqueries;
use crate::bridge::envelope::ErrorCode;

/// What a `CHECK` evaluates against the post-image.
#[derive(Debug, Clone, PartialEq)]
enum CheckBody {
    /// The whole expression reads the row alone.
    Row(SqlExpr),
    /// `operand [NOT] IN (subquery)`: `operand` reads the row, and the write
    /// carries the subquery's values.
    Membership { operand: SqlExpr, negated: bool },
}

/// One table `CHECK` constraint parsed once at registration.
#[derive(Debug, Clone, PartialEq)]
pub struct CompiledCheckConstraint {
    /// Constraint name, reported verbatim on failure.
    pub name: String,
    /// Original SQL check text, reported verbatim on failure.
    pub check_sql: String,
    body: Result<CheckBody, ErrorCode>,
}

impl CompiledCheckConstraint {
    /// Compile one wire constraint into a Data Plane evaluator.
    pub fn compile(def: &CheckConstraintWire) -> Self {
        let parsed = match &def.membership {
            None => {
                nodedb_query::expr_parse::parse_generated_expr(&strip_new_prefix(&def.check_sql))
                    .map(|(expr, _deps)| CheckBody::Row(expr))
            }
            Some(membership) => nodedb_query::expr_parse::parse_generated_expr(
                &membership.operand_sql,
            )
            .map(|(operand, _deps)| CheckBody::Membership {
                operand,
                negated: membership.negated,
            }),
        };
        let body = parsed.map_err(|e| ErrorCode::RejectedConstraint {
            constraint: "check".into(),
            detail: format!("CHECK constraint '{}' failed to parse: {e}", def.name),
        });
        Self {
            name: def.name.clone(),
            check_sql: def.check_sql.clone(),
            body,
        }
    }

    /// Compile every wire constraint declared on a collection.
    pub fn compile_all(defs: &[CheckConstraintWire]) -> Vec<Self> {
        defs.iter().map(Self::compile).collect()
    }

    /// Evaluate this constraint against one post-image row.
    ///
    /// Collapses via [`Edge::Check`]: `TRUE`, `NULL` (`UNKNOWN`), and
    /// non-zero values pass; `FALSE` (or zero/other falsey scalar) rejects
    /// with SQLSTATE `23514` (`check_violation`). Evaluation errors keep their
    /// own SQLSTATE (e.g. `22012` for division by zero).
    ///
    /// `IN` is `= ANY` and `NOT IN` is `<> ALL` over the values in
    /// `subqueries`, so a NULL value makes an unmatched operand `UNKNOWN`.
    pub fn evaluate<R: RowLookup + ?Sized>(
        &self,
        row: &R,
        crs: &CrsContext<'_>,
        subqueries: &CheckSubqueries,
    ) -> Result<(), ErrorCode> {
        let result = match self.body.as_ref().map_err(Clone::clone)? {
            CheckBody::Row(expr) => expr.eval_borrowed(row, crs).map_err(ErrorCode::from)?,
            CheckBody::Membership { operand, negated } => {
                let Some(values) = subqueries.values_of(self)? else {
                    return Ok(());
                };
                let operand = operand.eval_borrowed(row, crs).map_err(ErrorCode::from)?;
                let op = if *negated {
                    BinaryOp::NotEq
                } else {
                    BinaryOp::Eq
                };
                eval_quantified_compare(&operand, op, *negated, values).map_err(ErrorCode::from)?
            }
        };
        let truth = match result {
            Value::Integer(n) => Truth::from_bool(n != 0),
            ref other => Truth::from_value(other).unwrap_or(Truth::False),
        };
        if Edge::Check.admits(truth) {
            Ok(())
        } else {
            Err(ErrorCode::RejectedConstraint {
                constraint: "check".into(),
                detail: format!(
                    "CHECK constraint '{}' violated: {}",
                    self.name, self.check_sql
                ),
            })
        }
    }
}

/// Strip standalone `NEW.` prefixes (case-insensitive) outside single- and
/// double-quoted SQL literals so bare column expressions parse uniformly.
pub fn strip_new_prefix(sql: &str) -> String {
    let chars: Vec<char> = sql.chars().collect();
    let mut result = String::with_capacity(sql.len());
    let mut i = 0;

    while i < chars.len() {
        let ch = chars[i];
        if ch == '\'' || ch == '"' {
            let quote = ch;
            result.push(ch);
            i += 1;
            while i < chars.len() {
                let inner = chars[i];
                result.push(inner);
                i += 1;
                if inner == quote {
                    if i < chars.len() && chars[i] == quote {
                        result.push(chars[i]);
                        i += 1;
                    } else {
                        break;
                    }
                }
            }
            continue;
        }
        if i + 4 <= chars.len()
            && (chars[i] == 'n' || chars[i] == 'N')
            && (chars[i + 1] == 'e' || chars[i + 1] == 'E')
            && (chars[i + 2] == 'w' || chars[i + 2] == 'W')
            && chars[i + 3] == '.'
        {
            let preceded_by_ident =
                i > 0 && (chars[i - 1].is_ascii_alphanumeric() || chars[i - 1] == '_');
            if !preceded_by_ident {
                i += 4;
                continue;
            }
        }
        result.push(ch);
        i += 1;
    }
    result
}

#[cfg(test)]
#[path = "subquery_tests.rs"]
mod subquery_tests;

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn compile_one(sql: &str) -> CompiledCheckConstraint {
        CompiledCheckConstraint::compile(&CheckConstraintWire {
            name: "c_range".into(),
            check_sql: sql.into(),
            membership: None,
        })
    }

    fn row(pairs: &[(&str, Value)]) -> Value {
        let map: HashMap<String, Value> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect();
        Value::Object(map)
    }

    #[test]
    fn strip_new_prefix_is_case_and_quote_aware() {
        assert_eq!(strip_new_prefix("NEW.lo <= new.hi"), "lo <= hi");
        assert_eq!(strip_new_prefix("brand_new.lo > 0"), "brand_new.lo > 0");
        assert_eq!(
            strip_new_prefix("NEW.tag = 'NEW.keep''new.x'"),
            "tag = 'NEW.keep''new.x'"
        );
        assert_eq!(strip_new_prefix("\"NEW.col\" > 0"), "\"NEW.col\" > 0");
    }

    #[test]
    fn evaluate_handles_true_false_and_null_like_postgres() {
        let check = compile_one("NEW.lo <= NEW.hi");
        let crs = CrsContext::builtin_only();

        assert!(
            check
                .evaluate(
                    &row(&[("lo", Value::Integer(1)), ("hi", Value::Integer(5))]),
                    &crs,
                    &CheckSubqueries::Unresolved,
                )
                .is_ok()
        );
        assert!(
            check
                .evaluate(
                    &row(&[("lo", Value::Null), ("hi", Value::Integer(0))]),
                    &crs,
                    &CheckSubqueries::Unresolved,
                )
                .is_ok(),
            "NULL comparison yields UNKNOWN, which passes CHECK"
        );
        assert!(
            check
                .evaluate(
                    &row(&[("hi", Value::Integer(0))]),
                    &crs,
                    &CheckSubqueries::Unresolved
                )
                .is_ok(),
            "absent column evaluates as NULL/UNKNOWN and passes"
        );

        let err = check
            .evaluate(
                &row(&[("lo", Value::Integer(10)), ("hi", Value::Integer(5))]),
                &crs,
                &CheckSubqueries::Unresolved,
            )
            .expect_err("10 <= 5 must fail CHECK");
        assert!(matches!(
            err,
            ErrorCode::RejectedConstraint { ref constraint, .. } if constraint == "check"
        ));
    }

    #[test]
    fn evaluate_preserves_division_by_zero_sqlstate() {
        let check = compile_one("NEW.a / NEW.b > 0");
        let crs = CrsContext::builtin_only();
        let err = check
            .evaluate(
                &row(&[("a", Value::Integer(10)), ("b", Value::Integer(0))]),
                &crs,
                &CheckSubqueries::Unresolved,
            )
            .expect_err("division by zero must surface eval error");
        assert_eq!(err, ErrorCode::DivisionByZero);
    }
}
