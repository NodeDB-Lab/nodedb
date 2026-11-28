// SPDX-License-Identifier: Apache-2.0

//! Row-scope evaluator for [`SqlExpr`].
//!
//! `eval()` resolves column references against a single document. `eval_with_old()`
//! resolves `Column(..)` against the post-update ("new") document and `OldColumn(..)`
//! against the pre-update ("old") document — this is the path used by TRANSITION
//! CHECK and similar old/new diff predicates.

use nodedb_crs::{CrsContext, CrsError, UnknownSrid};
use nodedb_types::Value;

use crate::value_ops::{coerced_eq, is_truthy};

use super::binary::eval_binary_op;
use super::types::{SqlExpr, WHOLE_ROW_COLUMN};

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

/// Row scope for `SqlExpr::eval_scope`: how `Column(..)` and `OldColumn(..)`
/// resolve to `Value`s. The shared evaluator walks the AST once and calls
/// into this scope for every leaf column reference — both `eval()` and
/// `eval_with_old()` delegate here instead of duplicating the walk.
struct RowScope<'a> {
    /// Resolves the SRIDs geo functions meet.
    crs: &'a CrsContext<'a>,
    new_doc: &'a Value,
    /// Pre-update row, if this is an old/new evaluation (TRANSITION CHECK).
    /// `None` means `OldColumn(..)` resolves to `Null`, matching plain `eval`.
    old_doc: Option<&'a Value>,
    /// Incoming `EXCLUDED.*` row for
    /// `INSERT ... ON CONFLICT DO UPDATE SET col = EXCLUDED.col`. `None`
    /// means `ExcludedColumn(..)` resolves to `Null`, matching plain `eval`.
    excluded_doc: Option<&'a Value>,
}

impl<'a> RowScope<'a> {
    fn column(&self, name: &str) -> Value {
        row_field(self.new_doc, name)
    }

    fn old_column(&self, name: &str) -> Value {
        match self.old_doc {
            Some(old) => row_field(old, name),
            None => Value::Null,
        }
    }

    fn excluded_column(&self, name: &str) -> Value {
        match self.excluded_doc {
            Some(excluded) => row_field(excluded, name),
            None => Value::Null,
        }
    }
}

/// The value `name` references in `doc`: the whole document for
/// [`WHOLE_ROW_COLUMN`], else the field, else `Null`.
fn row_field(doc: &Value, name: &str) -> Value {
    if name == WHOLE_ROW_COLUMN {
        return doc.clone();
    }
    doc.get(name).cloned().unwrap_or(Value::Null)
}

impl SqlExpr {
    /// Evaluate this expression against a document.
    ///
    /// Column references look up fields in the document. Missing fields
    /// return `Null`. Arithmetic on non-numeric values returns `Null`.
    /// `OldColumn(..)` resolves to `Null` (use `eval_with_old` for the
    /// TRANSITION CHECK path).
    ///
    /// Returns `Err(EvalError::DivisionByZero)` if evaluation reaches a
    /// `/` or `%` with a zero divisor — every other
    /// historically-`NULL`-folding case (bad casts, wrong arg counts,
    /// unknown-value coercions) is unaffected and still evaluates to
    /// `Ok(Value::Null)`.
    ///
    /// Geo functions resolve SRIDs through `crs`.
    pub fn eval(&self, doc: &Value, crs: &CrsContext<'_>) -> Result<Value, EvalError> {
        self.eval_scope(&RowScope {
            crs,
            new_doc: doc,
            old_doc: None,
            excluded_doc: None,
        })
    }

    /// Evaluate with access to both NEW and OLD documents, used by
    /// TRANSITION CHECK predicates. `Column(name)` resolves against
    /// `new_doc`; `OldColumn(name)` resolves against `old_doc`.
    pub fn eval_with_old(
        &self,
        new_doc: &Value,
        old_doc: &Value,
        crs: &CrsContext<'_>,
    ) -> Result<Value, EvalError> {
        self.eval_scope(&RowScope {
            crs,
            new_doc,
            old_doc: Some(old_doc),
            excluded_doc: None,
        })
    }

    /// Evaluate with access to the incoming `EXCLUDED.*` row, used by
    /// `INSERT ... ON CONFLICT DO UPDATE`. `Column(name)` resolves
    /// against the existing (current) row `doc`; `ExcludedColumn(name)`
    /// resolves against `excluded`.
    pub fn eval_with_excluded(
        &self,
        doc: &Value,
        excluded: &Value,
        crs: &CrsContext<'_>,
    ) -> Result<Value, EvalError> {
        self.eval_scope(&RowScope {
            crs,
            new_doc: doc,
            old_doc: None,
            excluded_doc: Some(excluded),
        })
    }

    /// Shared walker: one match, one recursion scheme, parameterised by the
    /// row-scope so `eval` and `eval_with_old` can't drift out of sync.
    ///
    /// CASE and COALESCE stay short-circuiting: an untaken CASE branch or an
    /// already-satisfied COALESCE argument is never evaluated, so `CASE WHEN
    /// false THEN 1/0 ELSE 0 END` and `COALESCE(1, 1/0)` never reach the
    /// division and cannot raise `DivisionByZero`.
    fn eval_scope(&self, scope: &RowScope<'_>) -> Result<Value, EvalError> {
        match self {
            SqlExpr::Column(name) => Ok(scope.column(name)),
            SqlExpr::OldColumn(name) => Ok(scope.old_column(name)),
            SqlExpr::ExcludedColumn(name) => Ok(scope.excluded_column(name)),

            SqlExpr::Literal(v) => Ok(v.clone()),

            SqlExpr::BinaryOp { left, op, right } => {
                let l = left.eval_scope(scope)?;
                let r = right.eval_scope(scope)?;
                eval_binary_op(&l, *op, &r)
            }

            SqlExpr::Negate(inner) => super::unary::eval_negate(inner.eval_scope(scope)?),

            SqlExpr::Function { name, args } => {
                let evaluated: Vec<Value> = args
                    .iter()
                    .map(|a| a.eval_scope(scope))
                    .collect::<Result<_, EvalError>>()?;
                crate::functions::eval_function(name, &evaluated, scope.crs)
            }

            SqlExpr::Cast { expr, to_type } => {
                let v = expr.eval_scope(scope)?;
                crate::cast::eval_cast(&v, to_type)
            }

            SqlExpr::Case {
                operand,
                when_thens,
                else_expr,
            } => {
                let op_val = match operand {
                    Some(e) => Some(e.eval_scope(scope)?),
                    None => None,
                };
                for (when_expr, then_expr) in when_thens {
                    let when_val = when_expr.eval_scope(scope)?;
                    // A WHEN is taken only on `true`. A NULL operand or a NULL
                    // WHEN value compares as NULL, and a NULL condition is not
                    // taken.
                    let matches = match &op_val {
                        Some(ov) => {
                            !ov.is_null() && !when_val.is_null() && coerced_eq(ov, &when_val)
                        }
                        None => is_truthy(&when_val),
                    };
                    if matches {
                        return then_expr.eval_scope(scope);
                    }
                }
                match else_expr {
                    Some(e) => e.eval_scope(scope),
                    None => Ok(Value::Null),
                }
            }

            SqlExpr::Coalesce(exprs) => {
                for expr in exprs {
                    let v = expr.eval_scope(scope)?;
                    if !v.is_null() {
                        return Ok(v);
                    }
                }
                Ok(Value::Null)
            }

            SqlExpr::NullIf(a, b) => {
                let va = a.eval_scope(scope)?;
                let vb = b.eval_scope(scope)?;
                if coerced_eq(&va, &vb) {
                    Ok(Value::Null)
                } else {
                    Ok(va)
                }
            }

            SqlExpr::IsNull { expr, negated } => {
                let v = expr.eval_scope(scope)?;
                let is_null = v.is_null();
                Ok(Value::Bool(if *negated { !is_null } else { is_null }))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::types::BinaryOp;
    use super::*;

    fn crs() -> CrsContext<'static> {
        CrsContext::builtin_only()
    }

    fn doc() -> Value {
        Value::Object(
            [
                ("name".to_string(), Value::String("Alice".into())),
                ("age".to_string(), Value::Integer(30)),
                ("price".to_string(), Value::Float(10.5)),
                ("qty".to_string(), Value::Integer(4)),
                ("active".to_string(), Value::Bool(true)),
                ("email".to_string(), Value::Null),
            ]
            .into_iter()
            .collect(),
        )
    }

    #[test]
    fn column_ref() {
        let expr = SqlExpr::Column("name".into());
        assert_eq!(
            expr.eval(&doc(), &crs()).unwrap(),
            Value::String("Alice".into())
        );
    }

    #[test]
    fn missing_column() {
        let expr = SqlExpr::Column("missing".into());
        assert_eq!(expr.eval(&doc(), &crs()).unwrap(), Value::Null);
    }

    #[test]
    fn whole_row_column_is_the_document() {
        let expr = SqlExpr::Column(WHOLE_ROW_COLUMN.into());
        assert_eq!(expr.eval(&doc(), &crs()).unwrap(), doc());
        let old = SqlExpr::OldColumn(WHOLE_ROW_COLUMN.into());
        let before = Value::Object(Default::default());
        assert_eq!(old.eval_with_old(&doc(), &before, &crs()).unwrap(), before);
    }

    #[test]
    fn to_jsonb_of_the_whole_row_keeps_every_field_type() {
        let expr = SqlExpr::Function {
            name: "to_jsonb".into(),
            args: vec![SqlExpr::Column(WHOLE_ROW_COLUMN.into())],
        };
        assert_eq!(expr.eval(&doc(), &crs()).unwrap(), doc());
    }

    #[test]
    fn literal() {
        let expr = SqlExpr::Literal(Value::Integer(42));
        assert_eq!(expr.eval(&doc(), &crs()).unwrap(), Value::Integer(42));
    }

    #[test]
    fn add() {
        let expr = SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Column("price".into())),
            op: BinaryOp::Add,
            right: Box::new(SqlExpr::Literal(Value::Float(1.5))),
        };
        // float8 10.5 + 1.5 is float8 12.
        assert_eq!(expr.eval(&doc(), &crs()).unwrap(), Value::Float(12.0));
    }

    #[test]
    fn multiply() {
        let expr = SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Column("price".into())),
            op: BinaryOp::Mul,
            right: Box::new(SqlExpr::Column("qty".into())),
        };
        // float8 10.5 * 4 is float8 42.
        assert_eq!(expr.eval(&doc(), &crs()).unwrap(), Value::Float(42.0));
    }

    #[test]
    fn case_when() {
        let expr = SqlExpr::Case {
            operand: None,
            when_thens: vec![(
                SqlExpr::BinaryOp {
                    left: Box::new(SqlExpr::Column("age".into())),
                    op: BinaryOp::GtEq,
                    right: Box::new(SqlExpr::Literal(Value::Integer(18))),
                },
                SqlExpr::Literal(Value::String("adult".into())),
            )],
            else_expr: Some(Box::new(SqlExpr::Literal(Value::String("minor".into())))),
        };
        assert_eq!(
            expr.eval(&doc(), &crs()).unwrap(),
            Value::String("adult".into())
        );
    }

    #[test]
    fn coalesce() {
        let expr = SqlExpr::Coalesce(vec![
            SqlExpr::Column("email".into()),
            SqlExpr::Literal(Value::String("default@example.com".into())),
        ]);
        assert_eq!(
            expr.eval(&doc(), &crs()).unwrap(),
            Value::String("default@example.com".into())
        );
    }

    #[test]
    fn is_null() {
        let expr = SqlExpr::IsNull {
            expr: Box::new(SqlExpr::Column("email".into())),
            negated: false,
        };
        assert_eq!(expr.eval(&doc(), &crs()).unwrap(), Value::Bool(true));
    }

    // ── Division/modulo by zero ──────────────────────────────────────────────

    #[test]
    fn integer_division_by_zero_errors() {
        let expr = SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Literal(Value::Integer(1))),
            op: BinaryOp::Div,
            right: Box::new(SqlExpr::Literal(Value::Integer(0))),
        };
        assert_eq!(expr.eval(&doc(), &crs()), Err(EvalError::DivisionByZero));
    }

    #[test]
    fn float_division_by_zero_errors() {
        let expr = SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Literal(Value::Float(1.5))),
            op: BinaryOp::Div,
            right: Box::new(SqlExpr::Literal(Value::Float(0.0))),
        };
        assert_eq!(expr.eval(&doc(), &crs()), Err(EvalError::DivisionByZero));
    }

    #[test]
    fn decimal_division_by_decimal_zero_errors() {
        let expr = SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Literal(Value::Decimal(
                rust_decimal::Decimal::new(15, 1),
            ))),
            op: BinaryOp::Div,
            right: Box::new(SqlExpr::Literal(Value::Decimal(
                rust_decimal::Decimal::ZERO,
            ))),
        };
        assert_eq!(expr.eval(&doc(), &crs()), Err(EvalError::DivisionByZero));
    }

    #[test]
    fn modulo_by_zero_errors() {
        let expr = SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Literal(Value::Integer(5))),
            op: BinaryOp::Mod,
            right: Box::new(SqlExpr::Literal(Value::Integer(0))),
        };
        assert_eq!(expr.eval(&doc(), &crs()), Err(EvalError::DivisionByZero));
    }

    #[test]
    fn scalar_mod_function_by_zero_errors() {
        let expr = SqlExpr::Function {
            name: "mod".into(),
            args: vec![
                SqlExpr::Literal(Value::Integer(5)),
                SqlExpr::Literal(Value::Integer(0)),
            ],
        };
        assert_eq!(expr.eval(&doc(), &crs()), Err(EvalError::DivisionByZero));
    }

    /// An untaken CASE branch must never be evaluated — `1/0` in the THEN
    /// arm of a WHEN that doesn't match must not raise `DivisionByZero`.
    #[test]
    fn case_laziness_untaken_branch_not_evaluated() {
        let expr = SqlExpr::Case {
            operand: None,
            when_thens: vec![(
                SqlExpr::Literal(Value::Bool(false)),
                SqlExpr::BinaryOp {
                    left: Box::new(SqlExpr::Literal(Value::Integer(1))),
                    op: BinaryOp::Div,
                    right: Box::new(SqlExpr::Literal(Value::Integer(0))),
                },
            )],
            else_expr: Some(Box::new(SqlExpr::Literal(Value::Integer(0)))),
        };
        assert_eq!(expr.eval(&doc(), &crs()).unwrap(), Value::Integer(0));
    }

    /// COALESCE stops at the first non-null argument — a later `1/0`
    /// argument must never be evaluated once an earlier one is non-null.
    #[test]
    fn coalesce_laziness_short_circuits_before_division() {
        let expr = SqlExpr::Coalesce(vec![
            SqlExpr::Literal(Value::Integer(1)),
            SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Literal(Value::Integer(1))),
                op: BinaryOp::Div,
                right: Box::new(SqlExpr::Literal(Value::Integer(0))),
            },
        ]);
        assert_eq!(expr.eval(&doc(), &crs()).unwrap(), Value::Integer(1));
    }

    /// Control: `NULL + 1` still folds to `Ok(Null)` — non-division NULL
    /// propagation is untouched by this fix.
    #[test]
    fn null_arithmetic_still_folds_to_null() {
        let expr = SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Literal(Value::Null)),
            op: BinaryOp::Add,
            right: Box::new(SqlExpr::Literal(Value::Integer(1))),
        };
        assert_eq!(expr.eval(&doc(), &crs()).unwrap(), Value::Null);
    }

    /// Control: a valid (non-zero-divisor) division still succeeds.
    #[test]
    fn valid_division_still_succeeds() {
        let expr = SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Literal(Value::Integer(10))),
            op: BinaryOp::Div,
            right: Box::new(SqlExpr::Literal(Value::Integer(2))),
        };
        assert_eq!(expr.eval(&doc(), &crs()).unwrap(), Value::Integer(5));
    }

    /// Evaluate SQL `text` against the row `{a: 10, n: NULL, s: 'alice'}`.
    /// Column `m` is absent.
    fn sql(text: &str) -> Value {
        let (expr, _) = crate::expr_parse::parse_generated_expr(text).unwrap();
        let row = Value::Object(
            [
                ("a".to_string(), Value::Integer(10)),
                ("n".to_string(), Value::Null),
                ("s".to_string(), Value::String("alice".into())),
            ]
            .into_iter()
            .collect(),
        );
        expr.eval(&row, &crs()).unwrap()
    }

    /// A NULL column and an absent column compare as NULL, on either side.
    #[test]
    fn comparison_with_null_column_is_null() {
        for text in [
            "a > n",
            "n > a",
            "n = n",
            "a > m",
            "m < a",
            "m <> 1",
            "n = NULL",
            "a >= NULL",
        ] {
            assert_eq!(sql(text), Value::Null, "{text}");
        }
        assert_eq!(sql("a > 6"), Value::Bool(true));
    }

    /// `NOT` of NULL is NULL, and `NOT` of a NULL comparison stays NULL.
    #[test]
    fn not_null_is_null() {
        assert_eq!(sql("NOT NULL"), Value::Null);
        assert_eq!(sql("NOT (n > 6)"), Value::Null);
        assert_eq!(sql("NOT (a > 6)"), Value::Bool(false));
        assert_eq!(sql("NOT (n > 6 AND a > 6)"), Value::Null);
        assert_eq!(sql("NOT (n > 6 AND a > 60)"), Value::Bool(true));
    }

    /// `IN` with a NULL element and no match is NULL. `NOT IN` with a NULL
    /// element is NULL without a match and false with one.
    #[test]
    fn in_list_with_null_element() {
        assert_eq!(sql("a IN (10, NULL)"), Value::Bool(true));
        assert_eq!(sql("a IN (5, NULL)"), Value::Null);
        assert_eq!(sql("a IN (5, 6)"), Value::Bool(false));
        assert_eq!(sql("n IN (5, 6)"), Value::Null);
        assert_eq!(sql("a NOT IN (10, NULL)"), Value::Bool(false));
        assert_eq!(sql("a NOT IN (5, NULL)"), Value::Null);
        assert_eq!(sql("a NOT IN (5, 6)"), Value::Bool(true));
        assert_eq!(sql("n NOT IN (5, 6)"), Value::Null);
    }

    /// `BETWEEN` with a NULL operand or bound is NULL unless a known bound
    /// already fails.
    #[test]
    fn between_with_null() {
        assert_eq!(sql("n BETWEEN 1 AND 20"), Value::Null);
        assert_eq!(sql("n NOT BETWEEN 1 AND 20"), Value::Null);
        assert_eq!(sql("a BETWEEN 1 AND NULL"), Value::Null);
        assert_eq!(sql("a BETWEEN 11 AND NULL"), Value::Bool(false));
        assert_eq!(sql("a BETWEEN 1 AND 20"), Value::Bool(true));
    }

    /// `LIKE`, `ILIKE` and their negations with a NULL operand are NULL.
    #[test]
    fn like_with_null() {
        assert_eq!(sql("n LIKE 'a%'"), Value::Null);
        assert_eq!(sql("n NOT LIKE 'a%'"), Value::Null);
        assert_eq!(sql("s ILIKE NULL"), Value::Null);
        assert_eq!(sql("s NOT ILIKE NULL"), Value::Null);
        assert_eq!(sql("s LIKE 'a%'"), Value::Bool(true));
    }

    /// A WHEN whose condition is NULL is not taken.
    #[test]
    fn case_with_null_condition_takes_else() {
        assert_eq!(sql("CASE WHEN n > 6 THEN 1 ELSE 0 END"), Value::Integer(0));
        assert_eq!(sql("CASE WHEN n > 6 THEN 1 END"), Value::Null);
        assert_eq!(sql("CASE WHEN a > 6 THEN 1 ELSE 0 END"), Value::Integer(1));
        assert_eq!(sql("COALESCE(n, 0) + 1 > 6"), Value::Bool(false));
        assert_eq!(sql("COALESCE(m, a) + 1 > 6"), Value::Bool(true));
    }

    /// A simple CASE with a NULL operand or a NULL WHEN value matches no
    /// branch, as `NULL = NULL` is NULL.
    #[test]
    fn simple_case_never_matches_null() {
        let case = |operand: Value, when: Value| SqlExpr::Case {
            operand: Some(Box::new(SqlExpr::Literal(operand))),
            when_thens: vec![(SqlExpr::Literal(when), SqlExpr::Literal(Value::Integer(1)))],
            else_expr: Some(Box::new(SqlExpr::Literal(Value::Integer(0)))),
        };
        let eval = |e: SqlExpr| e.eval(&doc(), &crs()).unwrap();
        assert_eq!(eval(case(Value::Null, Value::Null)), Value::Integer(0));
        assert_eq!(
            eval(case(Value::Integer(1), Value::Null)),
            Value::Integer(0)
        );
        assert_eq!(
            eval(case(Value::Null, Value::Integer(1))),
            Value::Integer(0)
        );
        assert_eq!(
            eval(case(Value::Integer(1), Value::Integer(1))),
            Value::Integer(1)
        );
    }

    /// `IS NULL` and `IS NOT NULL` of a NULL comparison are two-valued.
    #[test]
    fn is_null_of_a_null_predicate() {
        assert_eq!(sql("(n > 6) IS NULL"), Value::Bool(true));
        assert_eq!(sql("(a > 6) IS NULL"), Value::Bool(false));
        assert_eq!(sql("(m > 6) IS NOT NULL"), Value::Bool(false));
    }

    /// `IS DISTINCT FROM` over row columns: a NULL column and an absent
    /// column are both NULL, and NULL is not distinct from NULL.
    #[test]
    fn is_distinct_from_over_columns() {
        let row = Value::Object(
            [
                ("a".to_string(), Value::Integer(10)),
                ("b".to_string(), Value::Integer(10)),
                ("c".to_string(), Value::Integer(5)),
                ("n".to_string(), Value::Null),
            ]
            .into_iter()
            .collect(),
        );
        let test = |l: &str, op: BinaryOp, r: &str| {
            SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column(l.into())),
                op,
                right: Box::new(SqlExpr::Column(r.into())),
            }
            .eval(&row, &crs())
            .unwrap()
        };
        for (l, r, distinct) in [
            ("a", "b", false),
            ("a", "c", true),
            ("a", "n", true),
            ("n", "a", true),
            ("n", "n", false),
            ("n", "m", false),
            ("a", "m", true),
        ] {
            assert_eq!(
                test(l, BinaryOp::IsDistinctFrom, r),
                Value::Bool(distinct),
                "{l} IS DISTINCT FROM {r}"
            );
            assert_eq!(
                test(l, BinaryOp::IsNotDistinctFrom, r),
                Value::Bool(!distinct),
                "{l} IS NOT DISTINCT FROM {r}"
            );
        }
    }
}
