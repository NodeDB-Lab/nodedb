// SPDX-License-Identifier: Apache-2.0

//! Three-valued `ScanFilter` evaluation against `nodedb_types::Value` documents.

use std::cmp::Ordering;

use nodedb_crs::CrsContext;
use nodedb_types::Value;

use crate::expr::EvalError;
use crate::truth::{Edge, Truth, sql_cmp, sql_eq, sql_in};

use super::like;
use super::op::FilterOp;
use super::types::ScanFilter;

impl ScanFilter {
    /// Evaluate an AND-group of filters in Kleene three-valued logic,
    /// short-circuiting only on [`Truth::False`] or error.
    pub fn all_truth(
        group: &[ScanFilter],
        doc: &Value,
        crs: &CrsContext<'_>,
    ) -> Result<Truth, EvalError> {
        let mut acc = Truth::True;
        for f in group {
            acc = acc.and(f.eval_truth(doc, crs)?);
            if acc == Truth::False {
                return Ok(Truth::False);
            }
        }
        Ok(acc)
    }

    /// Evaluate an AND-group of filters against `doc`, collapsing once at the
    /// filter edge (`Edge::Filter.admits`).
    pub fn all_match_value(
        group: &[ScanFilter],
        doc: &Value,
        crs: &CrsContext<'_>,
    ) -> Result<bool, EvalError> {
        Ok(Edge::Filter.admits(Self::all_truth(group, doc, crs)?))
    }

    /// Evaluate `rls` fail-closed before user `WHERE` evaluation on `doc`.
    /// `False`, `Unknown`, and evaluation errors collapse to `false`.
    pub fn rls_admits_value(rls: &[ScanFilter], doc: &Value, crs: &CrsContext<'_>) -> bool {
        if rls.is_empty() {
            return true;
        }
        Self::all_truth(rls, doc, crs)
            .map(|truth| Edge::Policy.admits(truth))
            .unwrap_or(false)
    }

    /// Evaluate `rls` fail-closed first; evaluate `where_filters` with `?`
    /// only when `rls` admits the row.
    pub fn rls_then_where_value(
        rls: &[ScanFilter],
        where_filters: &[ScanFilter],
        doc: &Value,
        crs: &CrsContext<'_>,
    ) -> Result<bool, EvalError> {
        if !Self::rls_admits_value(rls, doc, crs) {
            return Ok(false);
        }
        Self::all_match_value(where_filters, doc, crs)
    }

    /// Evaluate this filter against `doc` in Kleene three-valued logic.
    pub fn eval_truth(&self, doc: &Value, crs: &CrsContext<'_>) -> Result<Truth, EvalError> {
        match self.op {
            FilterOp::MatchAll | FilterOp::Exists | FilterOp::NotExists => {
                return Ok(Truth::True);
            }
            FilterOp::Or => return or_clauses_truth(&self.clauses, doc, crs),
            FilterOp::Not => {
                if self.clauses.is_empty() {
                    return Ok(Truth::False);
                }
                return Ok(or_clauses_truth(&self.clauses, doc, crs)?.not());
            }
            FilterOp::Expr => {
                return Ok(match &self.expr {
                    Some(expr) => Truth::from_truthy(&expr.eval(doc, crs)?),
                    None => Truth::False,
                });
            }
            _ => {}
        }

        // Absent fields evaluate identically to SQL NULL so `NOT (missing = 5)`
        // stays `Unknown` instead of collapsing to `True`.
        let field_val = doc
            .get(&self.field)
            .or_else(|| field_by_suffix(doc, &self.field))
            .unwrap_or(&Value::Null);

        Ok(self.eval_leaf_truth(doc, field_val))
    }

    /// Evaluate this filter against `doc` and collapse once at [`Edge::Filter`].
    pub fn matches_value(&self, doc: &Value, crs: &CrsContext<'_>) -> Result<bool, EvalError> {
        Ok(Edge::Filter.admits(self.eval_truth(doc, crs)?))
    }

    fn eval_leaf_truth(&self, doc: &Value, field_val: &Value) -> Truth {
        match self.op {
            FilterOp::MatchAll | FilterOp::Exists | FilterOp::NotExists => Truth::True,
            FilterOp::Or | FilterOp::Not | FilterOp::Expr => Truth::False,
            FilterOp::Eq
            | FilterOp::Ne
            | FilterOp::Gt
            | FilterOp::Gte
            | FilterOp::Lt
            | FilterOp::Lte => order_truth(self.op, sql_cmp(field_val, &self.value)),
            FilterOp::Contains => {
                if field_val.is_null() || self.value.is_null() {
                    Truth::Unknown
                } else if let (Some(s), Some(pattern)) = (field_val.as_str(), self.value.as_str()) {
                    Truth::from_bool(s.contains(pattern))
                } else {
                    Truth::False
                }
            }
            FilterOp::Like => like_truth(field_val, &self.value, false, false),
            FilterOp::NotLike => like_truth(field_val, &self.value, false, true),
            FilterOp::Ilike => like_truth(field_val, &self.value, true, false),
            FilterOp::NotIlike => like_truth(field_val, &self.value, true, true),
            FilterOp::In => {
                in_truth_with(&self.value, field_val.is_null(), |v| sql_eq(field_val, v))
            }
            FilterOp::NotIn => {
                not_in_truth_with(&self.value, field_val.is_null(), |v| sql_eq(field_val, v))
            }
            FilterOp::IsNull => Truth::from_bool(field_val.is_null()),
            FilterOp::IsNotNull => Truth::from_bool(!field_val.is_null()),
            FilterOp::ArrayContains => {
                if field_val.is_null() || self.value.is_null() {
                    Truth::Unknown
                } else if let Some(arr) = field_val.as_array() {
                    sql_in(&self.value, arr)
                } else {
                    Truth::False
                }
            }
            FilterOp::ArrayContainsAll => {
                if field_val.is_null() {
                    Truth::Unknown
                } else if let (Some(field_arr), Some(needles)) =
                    (field_val.as_array(), self.value.as_array_iter())
                {
                    let mut acc = Truth::True;
                    for needle in needles {
                        acc = acc.and(sql_in(needle, field_arr));
                        if acc == Truth::False {
                            return Truth::False;
                        }
                    }
                    acc
                } else {
                    Truth::False
                }
            }
            FilterOp::ArrayOverlap => {
                if field_val.is_null() {
                    Truth::Unknown
                } else if let (Some(field_arr), Some(needles)) =
                    (field_val.as_array(), self.value.as_array_iter())
                {
                    let mut acc = Truth::False;
                    for needle in needles {
                        acc = acc.or(sql_in(needle, field_arr));
                        if acc == Truth::True {
                            return Truth::True;
                        }
                    }
                    acc
                } else {
                    Truth::False
                }
            }
            FilterOp::GtColumn
            | FilterOp::GteColumn
            | FilterOp::LtColumn
            | FilterOp::LteColumn
            | FilterOp::EqColumn
            | FilterOp::NeColumn => {
                let Some(other_col) = self.value.as_str() else {
                    return Truth::False;
                };
                let other_val = doc
                    .get(other_col)
                    .or_else(|| field_by_suffix(doc, other_col))
                    .unwrap_or(&Value::Null);
                column_compare_truth(self.op, field_val, other_val)
            }
        }
    }
}

fn or_clauses_truth(
    clauses: &[Vec<ScanFilter>],
    doc: &Value,
    crs: &CrsContext<'_>,
) -> Result<Truth, EvalError> {
    let mut acc = Truth::False;
    for clause in clauses {
        acc = acc.or(ScanFilter::all_truth(clause, doc, crs)?);
        if acc == Truth::True {
            return Ok(Truth::True);
        }
    }
    Ok(acc)
}

fn like_truth(field_val: &Value, pattern_val: &Value, icase: bool, negate: bool) -> Truth {
    if field_val.is_null() || pattern_val.is_null() {
        return Truth::Unknown;
    }
    match (field_val.as_str(), pattern_val.as_str()) {
        (Some(s), Some(pattern)) => {
            Truth::from_bool(like::sql_like_match(s, pattern, icase) != negate)
        }
        _ => Truth::False,
    }
}

/// Map a comparison ordering (`None` = NULL or incomparable) into [`Truth`].
pub(crate) fn order_truth(op: FilterOp, order: Option<Ordering>) -> Truth {
    let Some(order) = order else {
        return Truth::Unknown;
    };
    Truth::from_bool(match op {
        FilterOp::Eq | FilterOp::EqColumn => order == Ordering::Equal,
        FilterOp::Ne | FilterOp::NeColumn => order != Ordering::Equal,
        FilterOp::Gt | FilterOp::GtColumn => order == Ordering::Greater,
        FilterOp::Gte | FilterOp::GteColumn => order != Ordering::Less,
        FilterOp::Lt | FilterOp::LtColumn => order == Ordering::Less,
        FilterOp::Lte | FilterOp::LteColumn => order != Ordering::Greater,
        _ => return Truth::Unknown,
    })
}

/// Evaluate SQL `IN (list...)` in three-valued logic with a custom matcher.
pub(crate) fn in_truth_with<'a>(
    list: &'a Value,
    field_is_null: bool,
    mut eq_elem: impl FnMut(&'a Value) -> Truth,
) -> Truth {
    let Some(iter) = list.as_array_iter() else {
        return if field_is_null {
            Truth::Unknown
        } else {
            Truth::False
        };
    };
    let mut saw_unknown = false;
    for element in iter {
        if field_is_null {
            saw_unknown = true;
            continue;
        }
        match eq_elem(element) {
            Truth::True => return Truth::True,
            Truth::False => {}
            Truth::Unknown => saw_unknown = true,
        }
    }
    if saw_unknown {
        Truth::Unknown
    } else {
        Truth::False
    }
}

/// Evaluate SQL `NOT IN (list...)` in three-valued logic with a custom matcher.
pub(crate) fn not_in_truth_with<'a>(
    list: &'a Value,
    field_is_null: bool,
    eq_elem: impl FnMut(&'a Value) -> Truth,
) -> Truth {
    if list.as_array_iter().is_none() {
        return if field_is_null {
            Truth::Unknown
        } else {
            Truth::True
        };
    }
    in_truth_with(list, field_is_null, eq_elem).not()
}

/// Evaluate a column-vs-column comparison in three-valued logic.
pub(crate) fn column_compare_truth(op: FilterOp, left: &Value, right: &Value) -> Truth {
    match op {
        FilterOp::GtColumn
        | FilterOp::GteColumn
        | FilterOp::LtColumn
        | FilterOp::LteColumn
        | FilterOp::EqColumn
        | FilterOp::NeColumn => order_truth(op, sql_cmp(left, right)),
        _ => Truth::False,
    }
}

/// The field a bare name reaches in a row keyed `qualifier.column`: the
/// value under a key ending in `.name`. When several qualifiers carry the
/// name, the smallest key wins, so the choice does not depend on map order.
/// `None` for a qualified name, and when no key carries it.
fn field_by_suffix<'a>(doc: &'a Value, name: &str) -> Option<&'a Value> {
    if name.is_empty() || name.contains('.') {
        return None;
    }
    let Value::Object(map) = doc else {
        return None;
    };
    map.iter()
        .filter(|(key, _)| {
            key.strip_suffix(name)
                .is_some_and(|qualifier| qualifier.ends_with('.') && qualifier.len() > 1)
        })
        .min_by(|(a, _), (b, _)| a.cmp(b))
        .map(|(_, value)| value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::{BinaryOp, SqlExpr};

    fn eq_owner(owner: &str) -> ScanFilter {
        ScanFilter {
            field: "owner".into(),
            op: FilterOp::Eq,
            value: Value::String(owner.into()),
            clauses: vec![],
            expr: None,
        }
    }

    fn div_zero_eq_one() -> ScanFilter {
        ScanFilter {
            field: String::new(),
            op: FilterOp::Expr,
            value: Value::Null,
            clauses: vec![],
            expr: Some(SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::BinaryOp {
                    left: Box::new(SqlExpr::Literal(Value::Integer(1))),
                    op: BinaryOp::Div,
                    right: Box::new(SqlExpr::Column("val".into())),
                }),
                op: BinaryOp::Eq,
                right: Box::new(SqlExpr::Literal(Value::Integer(1))),
            }),
        }
    }

    fn doc(pairs: &[(&str, Value)]) -> Value {
        Value::Object(
            pairs
                .iter()
                .map(|(k, v)| ((*k).to_string(), v.clone()))
                .collect(),
        )
    }

    #[test]
    fn rls_then_where_value_suppresses_errors_on_hidden_rows() {
        let crs = CrsContext::builtin_only();
        let rls = [eq_owner("alice")];
        let where_div = [div_zero_eq_one()];

        for hidden in [
            doc(&[
                ("owner", Value::String("bob".into())),
                ("val", Value::Integer(0)),
            ]),
            doc(&[("owner", Value::Null), ("val", Value::Integer(0))]),
            doc(&[("val", Value::Integer(0))]),
        ] {
            assert!(!ScanFilter::rls_then_where_value(&rls, &where_div, &hidden, &crs).unwrap());
        }

        // Erroring RLS policy fails closed without touching WHERE.
        let bad_rls = [div_zero_eq_one()];
        let alice_zero = doc(&[
            ("owner", Value::String("alice".into())),
            ("val", Value::Integer(0)),
        ]);
        assert!(
            !ScanFilter::rls_then_where_value(&bad_rls, &where_div, &alice_zero, &crs).unwrap()
        );

        // Visible row surfaces WHERE division-by-zero cleanly.
        assert!(matches!(
            ScanFilter::rls_then_where_value(&rls, &where_div, &alice_zero, &crs),
            Err(EvalError::DivisionByZero)
        ));

        let alice_one = doc(&[
            ("owner", Value::String("alice".into())),
            ("val", Value::Integer(1)),
        ]);
        assert!(ScanFilter::rls_then_where_value(&rls, &where_div, &alice_one, &crs).unwrap());
    }
}
