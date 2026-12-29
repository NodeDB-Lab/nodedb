// SPDX-License-Identifier: Apache-2.0

//! The rows of a CTE or derived-table body, keyed by its output names.
//!
//! The outer query reads a CTE body or a derived table body by the names
//! the body declares (`amount`). A join body emits each projected column
//! under its qualified name (`o.amount`), so a join body is renamed before
//! it becomes a CTE definition, a derived table in FROM, or a derived JOIN
//! side. A LATERAL join is a join body too.

use crate::error::{Result, SqlError};
use crate::types::*;

/// The rows of the body of relation `name`, keyed by its output names once
/// the alias column list `declared` renames them by position.
///
/// `output` holds the columns the body's rows carry, in order. An empty list
/// renames nothing.
pub(crate) fn body_under_column_list(
    body: SqlPlan,
    name: &str,
    output: &[ColumnInfo],
    declared: &[String],
) -> Result<SqlPlan> {
    if declared.is_empty() {
        return Ok(rekey_join_output(body));
    }
    if output.is_empty() {
        return Err(SqlError::Unsupported {
            detail: format!(
                "relation '{name}' has a column alias list, and its body selects no named \
                 column. Name the columns in the body SELECT"
            ),
        });
    }
    if declared.len() > output.len() {
        return Err(SqlError::InvalidColumnReference {
            detail: format!(
                "table \"{name}\" has {} columns available but {} columns specified",
                output.len(),
                declared.len()
            ),
            secondary: None,
        });
    }
    let names: Vec<String> = output
        .iter()
        .enumerate()
        .map(|(index, column)| declared.get(index).unwrap_or(&column.name).clone())
        .collect();
    // A join body tells two columns of one name apart by their relation, so
    // its own projection takes the new names.
    let body = match renamed_join(body, &names) {
        Ok(renamed) => return Ok(renamed),
        Err(body) => rekey_join_output(*body),
    };
    // Any other body keys a value by its name alone, so two columns of one
    // name hold one value there.
    if let Some(twice) = output
        .iter()
        .enumerate()
        .find_map(|(i, c)| output[..i].iter().any(|b| b.name == c.name).then_some(c))
    {
        return Err(SqlError::Unsupported {
            detail: format!(
                "relation '{name}' has a column alias list, and its body gives two columns the \
                 name '{}'. Alias one of them in the body SELECT",
                twice.name
            ),
        });
    }
    let projection = output
        .iter()
        .zip(names)
        .map(|(column, alias)| Projection::Computed {
            expr: SqlExpr::Column {
                table: None,
                name: column.name.clone(),
            },
            alias,
        })
        .collect();
    Ok(tail(body, projection))
}

/// The join `body` with its projection renamed to `names` by position. The
/// body comes back unchanged when it is no join, or when its projection does
/// not list each output column, as a `*` does not.
fn renamed_join(body: SqlPlan, names: &[String]) -> std::result::Result<SqlPlan, Box<SqlPlan>> {
    let renamed = match &body {
        SqlPlan::Join { projection, .. } if projection.len() == names.len() => projection
            .iter()
            .zip(names)
            .map(|(item, name)| renamed_item(item, name))
            .collect::<Option<Vec<_>>>(),
        _ => None,
    };
    match (body, renamed) {
        (
            SqlPlan::Join {
                left,
                right,
                on,
                join_type,
                condition,
                limit,
                filters,
                ..
            },
            Some(projection),
        ) => Ok(SqlPlan::Join {
            left,
            right,
            on,
            join_type,
            condition,
            limit,
            projection,
            filters,
        }),
        (body, _) => Err(Box::new(body)),
    }
}

/// `item` emitted as `name`. `None` for an item that is no single column.
fn renamed_item(item: &Projection, name: &str) -> Option<Projection> {
    let expr = match item {
        Projection::Column(column) => match column.rsplit_once('.') {
            Some((table, column)) => SqlExpr::Column {
                table: Some(table.to_string()),
                name: column.to_string(),
            },
            None => SqlExpr::Column {
                table: None,
                name: column.clone(),
            },
        },
        Projection::Computed { expr, .. } => expr.clone(),
        Projection::Star | Projection::QualifiedStar(_) | Projection::CpComputed { .. } => {
            return None;
        }
    };
    Some(Projection::Computed {
        expr,
        alias: name.to_string(),
    })
}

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
