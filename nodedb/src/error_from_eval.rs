// SPDX-License-Identifier: BUSL-1.1

//! `nodedb_query::EvalError` into the crate error.

use crate::Error;

/// The `match` is exhaustive rather than a `_ =>` fallback, so a new
/// evaluator error picks its own `crate::Error` mapping instead of silently
/// inheriting one.
impl From<nodedb_query::EvalError> for Error {
    fn from(e: nodedb_query::EvalError) -> Self {
        match e {
            nodedb_query::EvalError::DivisionByZero => Self::DivisionByZero,
            nodedb_query::EvalError::UnknownFunction { name } => Self::UndefinedFunction { name },
            e @ nodedb_query::EvalError::ArgumentValue {
                function: "ntile", ..
            } => crate::control::server::shared::ddl::DdlError::new(
                nodedb_types::error::sqlstate::INVALID_ARGUMENT_FOR_NTILE_FUNCTION,
                e.to_string(),
            )
            .into(),
            e @ (nodedb_query::EvalError::VectorDimensionMismatch { .. }
            | nodedb_query::EvalError::ArgumentType { .. }
            | nodedb_query::EvalError::InvalidJsonPath { .. }
            | nodedb_query::EvalError::Crs { .. }
            | nodedb_query::EvalError::MixedSrid { .. }
            | nodedb_query::EvalError::Transform { .. }
            | nodedb_query::EvalError::Geometry { .. }
            | nodedb_query::EvalError::ArgumentValue { .. }) => Self::DataException {
                detail: e.to_string(),
            },
            nodedb_query::EvalError::MathDomain(fault) => match fault.class() {
                nodedb_query::expr::MathDomainClass::Logarithm => {
                    Self::InvalidArgumentForLogarithm {
                        detail: fault.to_string(),
                    }
                }
                nodedb_query::expr::MathDomainClass::PowerFunction => {
                    Self::InvalidArgumentForPowerFunction {
                        detail: fault.to_string(),
                    }
                }
            },
            e @ (nodedb_query::EvalError::NumericOverflow { .. }
            | nodedb_query::EvalError::NumericFieldOverflow { .. }
            | nodedb_query::EvalError::OutOfRange(_)
            | nodedb_query::EvalError::NumericSpecialValue { .. }) => {
                Self::NumericValueOutOfRange {
                    detail: e.to_string(),
                }
            }
            e @ nodedb_query::EvalError::InvalidTextRepresentation { .. } => {
                Self::InvalidTextRepresentation {
                    detail: e.to_string(),
                }
            }
            e @ nodedb_query::EvalError::InvalidDatetimeFormat { .. } => {
                Self::InvalidDatetimeFormat {
                    detail: e.to_string(),
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "error_from_eval_tests.rs"]
mod tests;
