// SPDX-License-Identifier: BUSL-1.1

//! DDL-time gate for a typeguard `DEFAULT` / `VALUE` expression.
//!
//! Both clauses store raw text and produce a field value on every write. The
//! Data Plane's `inject_defaults` reads that text with
//! `nodedb_query::expr_parse::parse_generated_expr` and evaluates it with
//! `SqlExpr::eval`, so a declaration the write path cannot evaluate is refused
//! here instead of at the first write.
//!
//! Two checks run, and neither evaluates the expression:
//! - The canonical declared-clause gate resolves every function name through
//!   the `FunctionRegistry`. `nodedb_query::functions::eval_function` answers
//!   `Null` for a name it does not know, so an unregistered name would store
//!   `Null` on every write and report nothing.
//! - The write path's own parser refuses what it cannot evaluate, including
//!   the non-deterministic functions a guard expression must not call.
//!
//! An unregistered function name raises SQLSTATE `42883`; every other
//! rejection raises SQLSTATE `42601`. `nextval` is refused outright, so
//! declaring a typeguard cannot advance a sequence.

use super::super::super::result::DdlError;
use super::super::column_default::validate_clause_expr;
use super::parse::err;

/// Refuse a typeguard `DEFAULT` or `VALUE` the engine cannot evaluate.
///
/// `clause` names the keyword the author wrote, so the message points at it.
pub(super) fn validate_injected_expr(
    field: &str,
    clause: &str,
    expr: &str,
) -> Result<(), DdlError> {
    let compiled = validate_clause_expr(clause, field, expr)?;
    // The classifier reads a bare `UUID_V7`, `ULID` or `current_timestamp` as
    // a generator or a volatile call, while the write path reads the same
    // spelling as a field reference and stores that field's value. A guard
    // clause evaluates on every write, so a volatile classification is
    // refused.
    if compiled.is_volatile() {
        return Err(err(
            "42601",
            &format!(
                "field '{field}': {clause} expression '{expr}' is non-deterministic; a \
                 typeguard {clause} is evaluated on every write"
            ),
        ));
    }
    nodedb_query::expr_parse::parse_generated_expr(expr).map_err(|error| {
        err(
            "42601",
            &format!("field '{field}': {clause} expression '{expr}' is invalid: {error}"),
        )
    })?;
    Ok(())
}

#[cfg(test)]
#[path = "injected_expr_tests.rs"]
mod tests;
