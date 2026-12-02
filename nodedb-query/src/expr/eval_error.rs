// SPDX-License-Identifier: Apache-2.0

//! Error type for row-scope [`SqlExpr`](super::types::SqlExpr) evaluation.

use nodedb_crs::{CrsError, UnknownSrid};

/// Error type for row-scope `SqlExpr` evaluation.
///
/// Mirrors the [`WindowError`](crate::window::WindowError) idiom: a small,
/// `thiserror`-derived enum living next to the evaluator it describes.
/// Wrong argument counts and unknown-value coercions fold to `Value::Null`.
/// These faults fail the statement instead:
/// - division or modulo by a zero divisor, SQLSTATE `22012`;
/// - a result outside its type's range: `bigint` or numeric arithmetic, a
///   cast to `bigint`, SQLSTATE `22003`;
/// - a `CAST` of text that spells no value of the type, SQLSTATE `22P02`,
///   and a `CAST` of NaN or an infinity to `NUMERIC`, SQLSTATE `22003`;
/// - a call to a function no evaluator implements. It never evaluates to a
///   silent `NULL`;
/// - a function argument it cannot compute on: vectors of different
///   dimensions, an argument of the wrong type, a malformed JSONPath.
///   SQLSTATE `22000`. A `NULL` argument stays `NULL` instead;
/// - an exact integer SUM past the `Decimal` range, SQLSTATE `22000`;
/// - a geometry SRID fault: an SRID no CRS defines, operands in different
///   SRIDs, or a coordinate outside a projection's domain. SQLSTATE `22000`;
/// - a geometry argument that does not parse (WKT, WKB, GeoJSON), or a
///   geometry operation that cannot run on its input. SQLSTATE `22000`;
/// - an argument whose value is out of range for the function. SQLSTATE
///   `22000`;
/// - a `sqrt`, logarithm or `power` argument outside the function's domain.
///   SQLSTATE `2201E` for a logarithm, `2201F` for the others.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum EvalError {
    #[error("division by zero")]
    DivisionByZero,
    #[error("function {name}() has no evaluator")]
    UnknownFunction {
        /// The function name as called.
        name: String,
    },
    /// Two vector operands have different dimensions. Same message shape
    /// as the vector engine's dimension error.
    #[error("{function}(): vector dimension mismatch: expected {expected}, got {got}")]
    VectorDimensionMismatch {
        function: &'static str,
        /// Dimension of the first operand.
        expected: usize,
        /// Dimension of the second operand.
        got: usize,
    },
    /// An argument holds a value of a type the function cannot compute on.
    #[error("{function}(): argument {position} must be {expected}, got {got}")]
    ArgumentType {
        function: &'static str,
        /// 1-based argument position.
        position: usize,
        expected: &'static str,
        /// `Value::type_name` of the argument received.
        got: &'static str,
    },
    /// A path argument is not a supported JSONPath.
    #[error("{function}(): invalid JSONPath {path:?}: {reason}")]
    InvalidJsonPath {
        function: &'static str,
        path: String,
        reason: String,
    },
    /// An exact integer aggregate total lies outside the `Decimal` range.
    #[error("{function}(): integer total out of range")]
    NumericOverflow { function: &'static str },
    /// An SRID argument, or an SRID a geometry declares, names no defined
    /// CRS. SQLSTATE `22000`.
    #[error("{function}(): {source}")]
    Crs {
        function: &'static str,
        source: UnknownSrid,
    },
    /// Two geometry operands are in different SRIDs. No implicit transform
    /// runs. SQLSTATE `22000`.
    #[error("{function}(): operands have different SRIDs {left} and {right}; use ST_Transform")]
    MixedSrid {
        function: &'static str,
        left: u32,
        right: u32,
    },
    /// A coordinate transform fails: a coordinate lies outside the region a
    /// projection is defined on, a CRS definition does not parse or has no
    /// PROJ-string form, or a coordinate epoch is out of range. SQLSTATE
    /// `22000`.
    #[error("{function}(): {source}")]
    Transform {
        function: &'static str,
        source: CrsError,
    },
    /// A geometry argument does not parse, or a geometry operation cannot
    /// run on its input. SQLSTATE `22000`.
    #[error("{function}(): {source}")]
    Geometry {
        function: &'static str,
        source: nodedb_spatial::SpatialError,
    },
    /// An argument holds a value outside the range the function accepts.
    /// SQLSTATE `22000`.
    #[error("{function}(): argument {position} {reason}")]
    ArgumentValue {
        function: &'static str,
        /// 1-based argument position.
        position: usize,
        reason: String,
    },
    /// A `CAST` of text that spells no value of the target type. SQLSTATE
    /// `22P02` (invalid_text_representation).
    #[error("invalid input syntax for type {type_name}: \"{text}\"")]
    InvalidTextRepresentation {
        type_name: &'static str,
        text: String,
    },
    /// A `CAST` to a timestamp type of text that spells no instant.
    /// SQLSTATE `22007` (invalid_datetime_format).
    #[error("invalid input syntax for type {type_name}: \"{text}\"")]
    InvalidDatetimeFormat {
        type_name: &'static str,
        text: String,
    },
    /// A `CAST` to `DECIMAL(p,s)` of a value whose integer part the typmod
    /// cannot hold. SQLSTATE `22003` (numeric_value_out_of_range).
    #[error("numeric field overflow: {detail}")]
    NumericFieldOverflow { detail: String },
    /// A value outside the range of its result type. SQLSTATE `22003`
    /// (numeric_value_out_of_range).
    #[error("{0}")]
    OutOfRange(super::OutOfRange),
    /// A `CAST` to `NUMERIC` of NaN or an infinity, which `Decimal` cannot
    /// hold. SQLSTATE `22003` (numeric_value_out_of_range).
    #[error("cannot convert {value} to numeric")]
    NumericSpecialValue {
        /// `NaN`, `Infinity` or `-Infinity`.
        value: &'static str,
    },
    /// An argument outside the domain of `sqrt`, a logarithm or `power`.
    /// SQLSTATE `2201E` for a logarithm, `2201F` otherwise; see
    /// [`super::MathDomain::class`].
    #[error("{0}")]
    MathDomain(super::MathDomain),
}

impl EvalError {
    /// The fault a CRS operation in `function` raises. An unknown SRID keeps
    /// its own variant.
    pub fn from_crs(function: &'static str, e: CrsError) -> EvalError {
        match e {
            CrsError::Unknown(source) => EvalError::Crs { function, source },
            source @ (CrsError::OutOfDomain { .. }
            | CrsError::Parse(_)
            | CrsError::Epoch(_)
            | CrsError::ProjExport(_)) => EvalError::Transform { function, source },
        }
    }
}
