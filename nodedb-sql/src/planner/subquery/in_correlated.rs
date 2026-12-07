// SPDX-License-Identifier: Apache-2.0

//! Correlated `IN` and `NOT IN`: `x IN (SELECT v ... WHERE inner = outer)`.
//!
//! The inner query plans once. It projects the value under one working key
//! and each correlation column under another. `IN` is a semi join on the
//! correlation keys and the value key. `NOT IN` is a null-aware anti join
//! whose NULL rules apply within each outer row's group of inner rows.

use std::hash::{DefaultHasher, Hash, Hasher};

use nodedb_query::working_field::WORKING_FIELD_MARK;
use sqlparser::ast::{self, SetExpr};

use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::resolver::columns::TableScope;
use crate::types::*;

use super::correlate::{SubqueryForm, split_correlation};
use super::correlated_side::{
    corr_key, group_by_correlation, is_grouped, is_ungrouped_aggregate, keyed_item, query_bounds,
    refuse_cross_key_shapes, refuse_fetch, side_keys, side_query, side_select, single_item,
};
use super::extract::SubqueryJoin;
use super::in_list::{in_condition, isolate_working_columns};
use super::scalar::qualified_side;

/// The name inside the working key an IN subquery's value carries.
const IN_VALUE_COLUMN: &str = "in_value";

/// The working key an IN subquery's value carries in its own rows.
pub(crate) fn in_value_key() -> String {
    format!("{WORKING_FIELD_MARK}{IN_VALUE_COLUMN}")
}

/// The left-hand operand of a correlated `IN` / `NOT IN` predicate.
pub(super) enum CorrelatedInLhs<'a> {
    Column {
        /// The outer operand's column, as the probe rows key it.
        outer_col: &'a str,
        /// The outer operand, named as the outer scope's rows key it.
        outer_field: &'a str,
    },
    /// Any scalar expression evaluated per outer row against merged candidate rows.
    Expr(&'a SqlExpr),
}

/// What planning a correlated IN subquery reads.
pub(super) struct CorrelatedIn<'a> {
    pub subquery: &'a ast::Query,
    pub negated: bool,
    pub in_index: usize,
    pub lhs: CorrelatedInLhs<'a>,
    pub outer: &'a TableScope,
    pub catalog: &'a dyn SqlCatalog,
    pub functions: &'a FunctionRegistry,
    pub temporal: crate::TemporalScope,
}

/// Plan a correlated IN subquery as a semi join, or a correlated NOT IN as
/// a correlated null-aware anti join (for column operands) or residual-filtered
/// anti join (for expression operands). `None` when the subquery reads no outer
/// column, or is no plain single-item SELECT.
///
/// For column operands, the value key is the last join key, after every
/// correlation key. For expression operands, the join pairs on correlation keys
/// alone and compares the left expression against the right value column in the
/// join condition.
pub(super) fn try_plan_correlated_in(args: CorrelatedIn<'_>) -> Result<Option<SubqueryJoin>> {
    let CorrelatedIn {
        subquery,
        negated,
        in_index,
        lhs,
        outer,
        catalog,
        functions,
        temporal,
    } = args;
    let SetExpr::Select(select) = subquery.body.as_ref() else {
        return Ok(None);
    };
    if subquery.with.is_some() {
        return Ok(None);
    }
    let Some((value, _)) = single_item(select) else {
        return Ok(None);
    };
    let body = split_correlation(
        select,
        outer,
        SubqueryForm::In,
        catalog,
        functions,
        temporal,
    )?;
    if !body.is_correlated() {
        return Ok(None);
    }
    refuse_cross_key_shapes(select, SubqueryForm::In)?;
    refuse_fetch(subquery, SubqueryForm::In)?;
    let (limit, offset) = query_bounds(subquery)?;
    if limit.is_some() || offset > 0 {
        return Err(SqlError::FeatureNotSupported {
            detail: "LIMIT or OFFSET inside IN that reads the outer query is not supported".into(),
        });
    }
    // An ungrouped aggregate reaches here only as `NOT IN` with HAVING. An
    // outer row with no inner rows then holds one empty-input row or none,
    // as HAVING decides, which no group of the join holds.
    if is_ungrouped_aggregate(select, functions) {
        return Err(SqlError::FeatureNotSupported {
            detail: "NOT IN over an aggregate with HAVING and no GROUP BY that reads the \
                     outer query is not supported"
                .into(),
        });
    }

    let value_key = in_value_key();
    let qualifier = in_side_qualifier(in_index, subquery);
    let mut inner = side_select(select, &body, vec![keyed_item(value, &value_key)]);
    if is_grouped(select) {
        group_by_correlation(&mut inner, &body, SubqueryForm::In)?;
    }
    let inner_plan = crate::planner::select::plan_query(
        &side_query(subquery, inner),
        catalog,
        functions,
        temporal,
    )?;

    let mut on = side_keys(&body);
    let mut outer_fields = body.outer_fields;
    match lhs {
        CorrelatedInLhs::Column {
            outer_col,
            outer_field,
        } => {
            on.push((outer_col.to_string(), value_key));
            outer_fields.push(outer_field.to_string());
            Ok(Some(SubqueryJoin {
                on,
                outer_fields,
                inner_plan: qualified_side(&qualifier, inner_plan),
                join_type: if negated {
                    JoinType::AntiNullAwareCorrelated
                } else {
                    JoinType::Semi
                },
                condition: None,
            }))
        }
        CorrelatedInLhs::Expr(lhs_expr) => {
            let mut working_keys: Vec<String> = (0..on.len()).map(corr_key).collect();
            working_keys.push(value_key.clone());
            let inner_plan = isolate_working_columns(inner_plan, &working_keys);
            let rhs_ref = SqlExpr::Column {
                table: Some(qualifier.clone()),
                name: value_key,
            };
            Ok(Some(SubqueryJoin {
                on,
                outer_fields,
                inner_plan: qualified_side(&qualifier, inner_plan),
                join_type: if negated {
                    JoinType::Anti
                } else {
                    JoinType::Semi
                },
                condition: Some(in_condition(lhs_expr.clone(), rhs_ref, negated)),
            }))
        }
    }
}

/// The working qualifier of an IN subquery side. The position index and hash of
/// the subquery's text keep sides of distinct IN predicates apart even when
/// they query the same subquery text.
pub(super) fn in_side_qualifier(index: usize, subquery: &ast::Query) -> String {
    let mut hasher = DefaultHasher::new();
    subquery.to_string().hash(&mut hasher);
    format!("{WORKING_FIELD_MARK}in_{index}_{:016x}", hasher.finish())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The value key and the side qualifier are working keys.
    #[test]
    fn the_in_keys_are_working_keys() {
        assert!(nodedb_query::working_field::is_working_field(
            &in_value_key()
        ));
        let statements = crate::parser::statement::parse_sql("SELECT a FROM t").expect("parse");
        let ast::Statement::Query(query) = &statements[0] else {
            panic!("expected a query");
        };
        assert!(nodedb_query::working_field::is_working_field(
            &in_side_qualifier(0, query)
        ));
        assert_ne!(in_side_qualifier(0, query), in_side_qualifier(1, query));
    }
}
