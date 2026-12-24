// SPDX-License-Identifier: Apache-2.0

//! The rows of a CTE or derived-table body, keyed by its output names.
//!
//! The outer query reads a CTE body or a derived table body by the names
//! the body declares (`amount`). A join body emits each projected column
//! under its qualified name (`o.amount`), so a join body is renamed before
//! it becomes a CTE definition, a derived table in FROM, or a derived JOIN
//! side. A LATERAL join is a join body too.

use crate::types::*;

/// A body's rows keyed by its output column names.
///
/// Each qualified column of a join body's final projection is renamed to its
/// bare name. A top-k or loop LATERAL join writes no renamed column, so a tail
/// over its merged rows does. A join with no projection, a `*`, and every
/// other body already emit their output names.
pub(crate) fn rekey_join_output(body: SqlPlan) -> SqlPlan {
    match body {
        SqlPlan::Join {
            left,
            right,
            on,
            join_type,
            condition,
            limit,
            projection,
            filters,
        } => SqlPlan::Join {
            left,
            right,
            on,
            join_type,
            condition,
            limit,
            projection: bare_named(projection),
            filters,
        },
        SqlPlan::Subquery {
            input,
            filters,
            projection,
            window_functions,
            sort_keys,
            offset,
            distinct,
            limit,
        } if matches!(
            *input,
            SqlPlan::Join { .. } | SqlPlan::LateralTopK(_) | SqlPlan::LateralLoop(_)
        ) =>
        {
            // An empty tail projection passes the join's own columns
            // through, so the tail takes the join's projection, renamed. The
            // join evaluates its entries, so the tail reads their values.
            let projection = if projection.is_empty() {
                match input.as_ref() {
                    SqlPlan::Join { projection, .. }
                    | SqlPlan::LateralTopK(LateralTopKPlan { projection, .. })
                    | SqlPlan::LateralLoop(LateralLoopPlan { projection, .. }) => {
                        super::post_process::read_evaluated_values(bare_named(projection.clone()))
                    }
                    _ => Vec::new(),
                }
            } else {
                bare_named(projection)
            };
            SqlPlan::Subquery {
                input,
                filters,
                projection,
                window_functions,
                sort_keys,
                offset,
                distinct,
                limit,
            }
        }
        SqlPlan::LateralTopK(mut plan) if holds_named_entry(&plan.projection) => {
            let projection = bare_named(std::mem::take(&mut plan.projection));
            tail(SqlPlan::LateralTopK(plan), projection)
        }
        SqlPlan::LateralLoop(mut plan) if holds_named_entry(&plan.projection) => {
            let projection = bare_named(std::mem::take(&mut plan.projection));
            tail(SqlPlan::LateralLoop(plan), projection)
        }
        other => other,
    }
}

/// Whether `projection` names an output column beside its stars.
fn holds_named_entry(projection: &[Projection]) -> bool {
    projection
        .iter()
        .any(|p| !matches!(p, Projection::Star | Projection::QualifiedStar(_)))
}

/// `projection` over the rows of `input`.
fn tail(input: SqlPlan, projection: Vec<Projection>) -> SqlPlan {
    SqlPlan::Subquery {
        input: Box::new(input),
        filters: Vec::new(),
        projection,
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        offset: 0,
        distinct: false,
        limit: None,
    }
}

/// `projection` with each qualified column emitted under its bare name.
fn bare_named(projection: Vec<Projection>) -> Vec<Projection> {
    projection
        .into_iter()
        .map(|item| match item {
            Projection::Column(qualified) => match qualified.rsplit_once('.') {
                Some((table, name)) => Projection::Computed {
                    expr: SqlExpr::Column {
                        table: Some(table.to_string()),
                        name: name.to_string(),
                    },
                    alias: name.to_string(),
                },
                None => Projection::Column(qualified),
            },
            other => other,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn qualified_join_columns_are_emitted_under_their_bare_names() {
        let renamed = bare_named(vec![
            Projection::Column("o.amount".into()),
            Projection::Column("id".into()),
            Projection::Star,
        ]);
        assert!(matches!(
            &renamed[0],
            Projection::Computed { alias, expr: SqlExpr::Column { table: Some(t), name } }
                if alias == "amount" && t == "o" && name == "amount"
        ));
        assert!(matches!(&renamed[1], Projection::Column(c) if c == "id"));
        assert!(matches!(&renamed[2], Projection::Star));
    }

    fn body(projection: Vec<Projection>) -> SqlPlan {
        SqlPlan::LateralTopK(LateralTopKPlan {
            outer: Box::new(SqlPlan::ConstantResult {
                columns: Vec::new(),
                values: Vec::new(),
                cast_types: Vec::new(),
                volatile: false,
            }),
            outer_alias: Some("o".into()),
            inner_collection: "i".into(),
            inner_projection: vec![Projection::Column("v".into())],
            inner_filters: Vec::new(),
            inner_order_by: Vec::new(),
            inner_limit: 1,
            correlation_keys: Vec::new(),
            lateral_alias: "l".into(),
            projection,
            join_filters: Vec::new(),
            on_subqueries: Vec::new(),
            left_join: false,
            temporal: crate::TemporalScope::default(),
        })
    }

    /// A reader of the body finds `v`. Without the tail the rows hold `l.v`
    /// alone, and an aggregate over `v` reads NULL.
    #[test]
    fn a_lateral_body_takes_a_tail_that_names_its_columns() {
        let named = rekey_join_output(body(vec![Projection::Column("l.v".into())]));
        let SqlPlan::Subquery {
            input, projection, ..
        } = &named
        else {
            panic!("expected a tail, got {named:?}");
        };
        assert!(matches!(input.as_ref(), SqlPlan::LateralTopK(plan) if plan.projection.is_empty()));
        assert!(
            matches!(projection.as_slice(), [Projection::Computed { alias, .. }] if alias == "v")
        );
        let starred = rekey_join_output(body(vec![Projection::Star]));
        assert!(matches!(starred, SqlPlan::LateralTopK(_)));
    }
}
