// SPDX-License-Identifier: Apache-2.0

//! Primary-key prefilter of a vector search.
//!
//! A top-level `WHERE pk = v` or `WHERE pk IN (v, ...)` conjunct of a
//! `VectorSearch` names the only rows the search may rank. The pass moves it
//! out of the residual filters into `pk_prefilter`. The executor lowers the
//! keys to a candidate bitmap the index search honors, so the top-k is drawn
//! from those rows even when the nearest vectors lie outside them. Left as a
//! residual filter, the conjunct would run after an over-fetched top-k cut
//! and drop rows the cut never reached.

use nodedb_types::DatabaseId;

use crate::error::Result;
use crate::types::*;

/// Move the primary-key conjuncts of a `VectorSearch` plan's filters into its
/// `pk_prefilter`. Other plans are untouched.
pub(super) fn apply_vector_pk_prefilter(
    plan: &mut SqlPlan,
    catalog: &dyn SqlCatalog,
) -> Result<()> {
    let SqlPlan::VectorSearch {
        collection,
        filters,
        pk_prefilter,
        ..
    } = plan
    else {
        return Ok(());
    };
    let Some(info) = catalog.get_collection(DatabaseId::DEFAULT, collection)? else {
        return Ok(());
    };
    let Some(pk) = info.primary_key.as_deref() else {
        return Ok(());
    };
    let mut keys: Option<Vec<SqlValue>> = pk_prefilter.take();
    let mut kept: Vec<Filter> = Vec::with_capacity(filters.len());
    for filter in filters.drain(..) {
        match filter.expr {
            FilterExpr::Comparison {
                ref field,
                op: CompareOp::Eq,
                ref value,
            } if field == pk => {
                let found = if matches!(value, SqlValue::Null) {
                    Vec::new()
                } else {
                    vec![value.clone()]
                };
                restrict(&mut keys, found);
            }
            FilterExpr::InList {
                ref field,
                ref values,
            } if field == pk => {
                let found: Vec<SqlValue> = values
                    .iter()
                    .filter(|v| !matches!(v, SqlValue::Null))
                    .cloned()
                    .collect();
                restrict(&mut keys, found);
            }
            FilterExpr::Expr(expr) => {
                let mut residual: Vec<SqlExpr> = Vec::new();
                for conjunct in split_conjuncts(expr) {
                    match pk_keys(&conjunct, pk) {
                        Some(found) => restrict(&mut keys, found),
                        None => residual.push(conjunct),
                    }
                }
                if let Some(expr) = join_conjuncts(residual) {
                    kept.push(Filter {
                        expr: FilterExpr::Expr(expr),
                    });
                }
            }
            other => kept.push(Filter { expr: other }),
        }
    }
    *filters = kept;
    *pk_prefilter = keys;
    Ok(())
}

/// Intersect the admitted keys with `found`. The first restriction admits
/// exactly `found`.
fn restrict(keys: &mut Option<Vec<SqlValue>>, found: Vec<SqlValue>) {
    *keys = Some(match keys.take() {
        None => found,
        Some(admitted) => admitted.into_iter().filter(|k| found.contains(k)).collect(),
    });
}

/// The top-level `AND` operands of `expr`, in order.
fn split_conjuncts(expr: SqlExpr) -> Vec<SqlExpr> {
    match expr {
        SqlExpr::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
        } => {
            let mut out = split_conjuncts(*left);
            out.extend(split_conjuncts(*right));
            out
        }
        other => vec![other],
    }
}

/// `AND` of `conjuncts`, or `None` when there are none.
fn join_conjuncts(conjuncts: Vec<SqlExpr>) -> Option<SqlExpr> {
    conjuncts
        .into_iter()
        .reduce(|left, right| SqlExpr::BinaryOp {
            left: Box::new(left),
            op: BinaryOp::And,
            right: Box::new(right),
        })
}

/// The keys of `pk = literal` or `pk IN (literal, ...)`. `None` for any other
/// predicate, including an `IN` list holding a non-literal.
fn pk_keys(expr: &SqlExpr, pk: &str) -> Option<Vec<SqlValue>> {
    let is_pk = |e: &SqlExpr| matches!(e, SqlExpr::Column { name, .. } if name == pk);
    match expr {
        SqlExpr::BinaryOp {
            left,
            op: BinaryOp::Eq,
            right,
        } => match (left.as_ref(), right.as_ref()) {
            (column, SqlExpr::Literal(value)) | (SqlExpr::Literal(value), column)
                if is_pk(column) =>
            {
                if matches!(value, SqlValue::Null) {
                    Some(Vec::new())
                } else {
                    Some(vec![value.clone()])
                }
            }
            _ => None,
        },
        SqlExpr::InList {
            expr,
            list,
            negated: false,
        } if is_pk(expr) => {
            let mut keys = Vec::new();
            for item in list {
                match item {
                    SqlExpr::Literal(SqlValue::Null) => {}
                    SqlExpr::Literal(value) => keys.push(value.clone()),
                    _ => return None,
                }
            }
            Some(keys)
        }
        SqlExpr::QuantifiedCompare {
            left,
            op: BinaryOp::Eq,
            all: false,
            right,
        } if is_pk(left) => match right.as_ref() {
            SqlExpr::ArrayLiteral(list) => {
                let mut keys = Vec::new();
                for item in list {
                    match item {
                        SqlExpr::Literal(SqlValue::Null) => {}
                        SqlExpr::Literal(value) => keys.push(value.clone()),
                        _ => return None,
                    }
                }
                Some(keys)
            }
            _ => None,
        },
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::super::fixtures::plan_select_sql;
    use crate::types::*;

    /// The key prefilter and residual filter count of a vector search plan.
    fn vector_parts(sql: &str) -> (Option<Vec<SqlValue>>, usize) {
        match plan_select_sql(sql) {
            SqlPlan::VectorSearch {
                pk_prefilter,
                filters,
                ..
            } => (pk_prefilter, filters.len()),
            other => panic!("expected VectorSearch, got {other:?}"),
        }
    }

    #[test]
    fn an_id_in_list_becomes_the_prefilter() {
        let (keys, residual) = vector_parts(
            "SELECT id FROM embeddings WHERE id IN ('a', 'b') \
             ORDER BY vector_distance(embedding, [1.0, 0.0]) LIMIT 2",
        );
        assert_eq!(
            keys,
            Some(vec![
                SqlValue::String("a".into()),
                SqlValue::String("b".into())
            ])
        );
        assert_eq!(residual, 0);
    }

    #[test]
    fn other_conjuncts_stay_residual_filters() {
        let (keys, residual) = vector_parts(
            "SELECT id FROM embeddings WHERE tag = 'x' AND id = 'a' \
             ORDER BY vector_distance(embedding, [1.0, 0.0]) LIMIT 2",
        );
        assert_eq!(keys, Some(vec![SqlValue::String("a".into())]));
        assert_eq!(residual, 1);
    }

    #[test]
    fn a_disjunction_with_the_key_is_no_prefilter() {
        let (keys, residual) = vector_parts(
            "SELECT id FROM embeddings WHERE id = 'a' OR tag = 'x' \
             ORDER BY vector_distance(embedding, [1.0, 0.0]) LIMIT 2",
        );
        assert_eq!(keys, None);
        assert_eq!(residual, 1);
    }

    #[test]
    fn two_key_conjuncts_intersect() {
        let (keys, _) = vector_parts(
            "SELECT id FROM embeddings WHERE id IN ('a', 'b') AND id IN ('b', 'c') \
             ORDER BY vector_distance(embedding, [1.0, 0.0]) LIMIT 2",
        );
        assert_eq!(keys, Some(vec![SqlValue::String("b".into())]));
    }

    #[test]
    fn the_remote_client_form_is_a_prefiltered_search_of_the_default_column() {
        let plan = plan_select_sql(
            "SELECT * FROM embeddings WHERE id IN ('a') \
             ORDER BY vector_distance(ARRAY[1.0, 0.0]) LIMIT 2",
        );
        let SqlPlan::VectorSearch {
            field,
            pk_prefilter,
            top_k,
            ..
        } = plan
        else {
            panic!("expected VectorSearch, got {plan:?}");
        };
        assert_eq!(
            field, "",
            "no declared vector column: the collection-level index"
        );
        assert_eq!(pk_prefilter, Some(vec![SqlValue::String("a".into())]));
        assert_eq!(top_k, Some(2));
    }

    /// The prefilter reads the plan's WHERE filters, which
    /// `convert_where_to_filters` already coerced, so an instant-typed key
    /// prefilters by its typed instant: the form the INSERT path keys the
    /// row by (`sql_value_to_string` -> `to_iso8601`). A bare integer would
    /// bind no surrogate and empty the candidate bitmap.
    #[test]
    fn an_instant_typed_key_prefilters_by_its_instant() {
        let early = SqlValue::Timestamp(nodedb_types::datetime::NdbDateTime::from_micros(
            1_583_402_400_000_000,
        ));
        let (keys, residual) = vector_parts(
            "SELECT pk_at FROM timed_embeddings \
             WHERE pk_at IN (1583402400000, '2020-03-05 10:00:00') \
             ORDER BY vector_distance(embedding, [1.0, 0.0]) LIMIT 2",
        );
        assert_eq!(keys, Some(vec![early.clone(), early]));
        assert_eq!(residual, 0);
    }

    #[test]
    fn no_key_conjunct_is_no_prefilter() {
        let (keys, _) = vector_parts(
            "SELECT id FROM embeddings ORDER BY vector_distance(embedding, [1.0, 0.0]) LIMIT 2",
        );
        assert_eq!(keys, None);
    }

    #[test]
    fn pk_null_literal_never_enters_prefilter() {
        let (eq_null, eq_residual) = vector_parts(
            "SELECT id FROM embeddings WHERE id = NULL \
             ORDER BY vector_distance(embedding, [1.0, 0.0]) LIMIT 2",
        );
        assert_eq!(eq_null, Some(Vec::new()));
        assert_eq!(eq_residual, 0);

        let (in_with_null, in_residual) = vector_parts(
            "SELECT id FROM embeddings WHERE id IN ('a', NULL) \
             ORDER BY vector_distance(embedding, [1.0, 0.0]) LIMIT 2",
        );
        assert_eq!(in_with_null, Some(vec![SqlValue::String("a".into())]));
        assert_eq!(in_residual, 0);
    }
}
