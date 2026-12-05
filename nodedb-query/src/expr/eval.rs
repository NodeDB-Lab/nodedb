// SPDX-License-Identifier: Apache-2.0

//! Row-scope evaluator for [`SqlExpr`].
//!
//! `eval()` resolves column references against a single document. `eval_with_old()`
//! resolves `Column(..)` against the post-update ("new") document and `OldColumn(..)`
//! against the pre-update ("old") document — this is the path used by TRANSITION
//! CHECK and similar old/new diff predicates.

use std::borrow::Cow;
use std::collections::HashMap;
use std::hash::BuildHasher;
use std::marker::PhantomData;

use nodedb_crs::CrsContext;
use nodedb_types::Value;

use crate::value_ops::{coerced_eq, is_truthy};

use super::binary::eval_binary_op;
pub use super::eval_error::EvalError;
use super::types::{SqlExpr, WHOLE_ROW_COLUMN};

/// Borrowed or on-demand row lookup for [`SqlExpr::eval_borrowed`].
pub trait RowLookup {
    /// Look up `field` in the row, returning `None` when absent.
    fn get(&self, field: &str) -> Option<Cow<'_, Value>>;

    /// Materialize the whole row for `*` ([`WHOLE_ROW_COLUMN`]).
    ///
    /// Defaults to `Value::Null` for lookup sources that cannot enumerate
    /// all fields.
    fn whole_row(&self) -> Value {
        Value::Null
    }
}

impl<T: RowLookup + ?Sized> RowLookup for &T {
    fn get(&self, field: &str) -> Option<Cow<'_, Value>> {
        (**self).get(field)
    }

    fn whole_row(&self) -> Value {
        (**self).whole_row()
    }
}

impl RowLookup for Value {
    fn get(&self, field: &str) -> Option<Cow<'_, Value>> {
        Value::get(self, field).map(Cow::Borrowed)
    }

    fn whole_row(&self) -> Value {
        self.clone()
    }
}

impl<S: BuildHasher> RowLookup for HashMap<String, Value, S> {
    fn get(&self, field: &str) -> Option<Cow<'_, Value>> {
        HashMap::get(self, field).map(Cow::Borrowed)
    }

    fn whole_row(&self) -> Value {
        Value::Object(self.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
    }
}

impl<S: BuildHasher> RowLookup for HashMap<&str, &Value, S> {
    fn get(&self, field: &str) -> Option<Cow<'_, Value>> {
        HashMap::get(self, field).copied().map(Cow::Borrowed)
    }

    fn whole_row(&self) -> Value {
        Value::Object(
            self.iter()
                .map(|(&k, &v)| (k.to_string(), v.clone()))
                .collect(),
        )
    }
}

impl RowLookup for (&[String], &[Value]) {
    fn get(&self, field: &str) -> Option<Cow<'_, Value>> {
        let (names, values) = *self;
        let len = names.len().min(values.len());
        let idx = names[..len].iter().rposition(|name| name == field)?;
        values.get(idx).map(Cow::Borrowed)
    }

    fn whole_row(&self) -> Value {
        let (names, values) = *self;
        Value::Object(
            names
                .iter()
                .zip(values.iter())
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        )
    }
}

impl RowLookup for [(&str, &Value)] {
    fn get(&self, field: &str) -> Option<Cow<'_, Value>> {
        self.iter()
            .rfind(|(name, _)| *name == field)
            .map(|(_, val)| Cow::Borrowed(*val))
    }

    fn whole_row(&self) -> Value {
        Value::Object(
            self.iter()
                .map(|&(k, v)| (k.to_string(), v.clone()))
                .collect(),
        )
    }
}

/// Private field-resolution interface shared between [`RowScope`] and
/// [`ClosureScope`] so every `SqlExpr` evaluator shares one AST walk.
trait FieldResolver {
    fn column(&self, name: &str) -> Value;
    fn old_column(&self, name: &str) -> Value;
    fn excluded_column(&self, name: &str) -> Value;
}

/// Row scope for `SqlExpr::eval_scope`: resolves `Column(..)`,
/// `OldColumn(..)`, and `ExcludedColumn(..)` against [`RowLookup`] inputs.
struct RowScope<'a, R: RowLookup + ?Sized> {
    new_row: &'a R,
    /// Pre-update row, if this is an old/new evaluation (TRANSITION CHECK).
    /// `None` means `OldColumn(..)` resolves to `Null`, matching plain `eval`.
    old_row: Option<&'a R>,
    /// Incoming `EXCLUDED.*` row for
    /// `INSERT ... ON CONFLICT DO UPDATE SET col = EXCLUDED.col`. `None`
    /// means `ExcludedColumn(..)` resolves to `Null`, matching plain `eval`.
    excluded_row: Option<&'a R>,
}

impl<R: RowLookup + ?Sized> FieldResolver for RowScope<'_, R> {
    fn column(&self, name: &str) -> Value {
        row_field(self.new_row, name)
    }

    fn old_column(&self, name: &str) -> Value {
        match self.old_row {
            Some(old) => row_field(old, name),
            None => Value::Null,
        }
    }

    fn excluded_column(&self, name: &str) -> Value {
        match self.excluded_row {
            Some(excluded) => row_field(excluded, name),
            None => Value::Null,
        }
    }
}

/// Closure-backed scope for [`SqlExpr::eval_with`]. `OldColumn(..)` and
/// `ExcludedColumn(..)` resolve to `Null`.
struct ClosureScope<'a, 'b, F: ?Sized> {
    lookup: &'b F,
    _cow_lifetime: PhantomData<&'a ()>,
}

impl<'a, F> FieldResolver for ClosureScope<'a, '_, F>
where
    F: Fn(&str) -> Option<Cow<'a, Value>> + ?Sized,
{
    fn column(&self, name: &str) -> Value {
        (self.lookup)(name).map_or(Value::Null, Cow::into_owned)
    }

    fn old_column(&self, _name: &str) -> Value {
        Value::Null
    }

    fn excluded_column(&self, _name: &str) -> Value {
        Value::Null
    }
}

/// The value `name` references in `row`: the whole row for
/// [`WHOLE_ROW_COLUMN`], else the field, else `Null`.
fn row_field<R: RowLookup + ?Sized>(row: &R, name: &str) -> Value {
    if name == WHOLE_ROW_COLUMN {
        return row.whole_row();
    }
    row.get(name).map_or(Value::Null, Cow::into_owned)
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
        self.eval_borrowed(doc, crs)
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
        self.eval_scope(
            &RowScope {
                new_row: new_doc,
                old_row: Some(old_doc),
                excluded_row: None,
            },
            crs,
        )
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
        self.eval_scope(
            &RowScope {
                new_row: doc,
                old_row: None,
                excluded_row: Some(excluded),
            },
            crs,
        )
    }

    /// Evaluate this expression against any [`RowLookup`] row without
    /// materializing a `Value::Object`.
    ///
    /// `OldColumn(..)` and `ExcludedColumn(..)` resolve to `Null`.
    pub fn eval_borrowed<R: RowLookup + ?Sized>(
        &self,
        row: &R,
        crs: &CrsContext<'_>,
    ) -> Result<Value, EvalError> {
        self.eval_scope(
            &RowScope {
                new_row: row,
                old_row: None,
                excluded_row: None,
            },
            crs,
        )
    }

    /// Evaluate this expression using a field-lookup closure without
    /// materializing a `Value::Object`.
    ///
    /// Missing fields (`None`) and `OldColumn(..)` / `ExcludedColumn(..)`
    /// resolve to `Null`.
    pub fn eval_with<'a, F>(&self, lookup: &F, crs: &CrsContext<'_>) -> Result<Value, EvalError>
    where
        F: Fn(&str) -> Option<Cow<'a, Value>> + ?Sized,
    {
        self.eval_scope(
            &ClosureScope {
                lookup,
                _cow_lifetime: PhantomData,
            },
            crs,
        )
    }

    /// Shared walker: one match, one recursion scheme, parameterised by the
    /// field resolver so every evaluation entry point shares the same logic.
    ///
    /// CASE and COALESCE stay short-circuiting: an untaken CASE branch or an
    /// already-satisfied COALESCE argument is never evaluated, so `CASE WHEN
    /// false THEN 1/0 ELSE 0 END` and `COALESCE(1, 1/0)` never reach the
    /// division and cannot raise `DivisionByZero`.
    fn eval_scope<S: FieldResolver>(
        &self,
        scope: &S,
        crs: &CrsContext<'_>,
    ) -> Result<Value, EvalError> {
        match self {
            SqlExpr::Column(name) => Ok(scope.column(name)),
            SqlExpr::OldColumn(name) => Ok(scope.old_column(name)),
            SqlExpr::ExcludedColumn(name) => Ok(scope.excluded_column(name)),

            SqlExpr::Literal(v) => Ok(v.clone()),

            SqlExpr::BinaryOp { left, op, right } => {
                let l = left.eval_scope(scope, crs)?;
                let r = right.eval_scope(scope, crs)?;
                eval_binary_op(&l, *op, &r)
            }

            SqlExpr::Negate(inner) => super::unary::eval_negate(inner.eval_scope(scope, crs)?),

            SqlExpr::Function { name, args } => {
                let evaluated: Vec<Value> = args
                    .iter()
                    .map(|a| a.eval_scope(scope, crs))
                    .collect::<Result<_, EvalError>>()?;
                crate::functions::eval_function(name, &evaluated, crs)
            }

            SqlExpr::Cast { expr, to_type } => {
                let v = expr.eval_scope(scope, crs)?;
                crate::cast::eval_cast(&v, to_type)
            }

            SqlExpr::Case {
                operand,
                when_thens,
                else_expr,
            } => {
                let op_val = match operand {
                    Some(e) => Some(e.eval_scope(scope, crs)?),
                    None => None,
                };
                for (when_expr, then_expr) in when_thens {
                    let when_val = when_expr.eval_scope(scope, crs)?;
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
                        return then_expr.eval_scope(scope, crs);
                    }
                }
                match else_expr {
                    Some(e) => e.eval_scope(scope, crs),
                    None => Ok(Value::Null),
                }
            }

            SqlExpr::Coalesce(exprs) => {
                for expr in exprs {
                    let v = expr.eval_scope(scope, crs)?;
                    if !v.is_null() {
                        return Ok(v);
                    }
                }
                Ok(Value::Null)
            }

            SqlExpr::NullIf(a, b) => {
                let va = a.eval_scope(scope, crs)?;
                let vb = b.eval_scope(scope, crs)?;
                if coerced_eq(&va, &vb) {
                    Ok(Value::Null)
                } else {
                    Ok(va)
                }
            }

            SqlExpr::IsNull { expr, negated } => {
                let v = expr.eval_scope(scope, crs)?;
                let is_null = v.is_null();
                Ok(Value::Bool(if *negated { !is_null } else { is_null }))
            }

            SqlExpr::QuantifiedCompare {
                left,
                op,
                all,
                right,
            } => {
                let lhs = left.eval_scope(scope, crs)?;
                let rhs = right.eval_scope(scope, crs)?;
                eval_quantified_compare(&lhs, *op, *all, &rhs)
            }
        }
    }
}

/// Evaluate `lhs <op> ANY(rhs)` (`all = false`) or `lhs <op> ALL(rhs)`
/// (`all = true`) with exact PostgreSQL three-valued NULL semantics.
fn eval_quantified_compare(
    lhs: &Value,
    op: super::types::BinaryOp,
    all: bool,
    rhs: &Value,
) -> Result<Value, EvalError> {
    use super::types::BinaryOp;
    if !matches!(
        op,
        BinaryOp::Eq
            | BinaryOp::NotEq
            | BinaryOp::Gt
            | BinaryOp::GtEq
            | BinaryOp::Lt
            | BinaryOp::LtEq
    ) {
        return Err(EvalError::ArgumentType {
            function: if all { "ALL" } else { "ANY" },
            position: 2,
            expected: "comparison operator",
            got: "binary operator",
        });
    }
    let items = match rhs {
        Value::Null => return Ok(Value::Null),
        Value::Array(items) => items,
        other => {
            return Err(EvalError::ArgumentType {
                function: if all { "ALL" } else { "ANY" },
                position: 2,
                expected: "an array",
                got: other.type_name(),
            });
        }
    };
    if items.is_empty() {
        return Ok(Value::Bool(all));
    }
    let mut saw_null = false;
    if let Some(decided) = eval_quantified_items(lhs, op, all, items, &mut saw_null)? {
        return Ok(Value::Bool(decided));
    }
    Ok(if saw_null {
        Value::Null
    } else {
        Value::Bool(all)
    })
}

fn eval_quantified_items(
    lhs: &Value,
    op: super::types::BinaryOp,
    all: bool,
    items: &[Value],
    saw_null: &mut bool,
) -> Result<Option<bool>, EvalError> {
    let flatten_nested = !matches!(lhs, Value::Array(_));
    for elem in items {
        if flatten_nested && let Value::Array(sub) = elem {
            if let Some(decided) = eval_quantified_items(lhs, op, all, sub, saw_null)? {
                return Ok(Some(decided));
            }
            continue;
        }
        match eval_binary_op(lhs, op, elem)? {
            Value::Bool(b) => {
                if !all && b {
                    return Ok(Some(true));
                }
                if all && !b {
                    return Ok(Some(false));
                }
            }
            Value::Null => *saw_null = true,
            _ => *saw_null = true,
        }
    }
    Ok(None)
}
