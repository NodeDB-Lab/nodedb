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
    let emitted = emitted_names(&body)
        .filter(|emitted| emitted.len() == output.len())
        .unwrap_or_else(|| output.iter().map(|column| column.name.clone()).collect());
    let projection = emitted
        .into_iter()
        .zip(names)
        .map(|(name, alias)| Projection::Computed {
            expr: SqlExpr::Column { table: None, name },
            alias,
        })
        .collect();
    Ok(tail(body, projection))
}

/// The key each output column of `body` is emitted under, in order. `None`
/// for a body with no SELECT list of its own, or with a star in it.
///
/// An unaliased expression is keyed by its text over the relation, `n + 1`,
/// while the output column is named by its text as written, `x.n + 1`.
fn emitted_names(body: &SqlPlan) -> Option<Vec<String>> {
    if let SqlPlan::Subquery {
        input, projection, ..
    } = body
        && projection.is_empty()
    {
        return emitted_names(input);
    }
    let mut body = body.clone();
    let projection = super::post_process::body_projection_mut(&mut body)?;
    if projection.is_empty() {
        return None;
    }
    projection
        .iter()
        .map(|item| output_name(item).map(str::to_string))
        .collect()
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
                        let named = bare_named(projection.clone());
                        // A join with a star evaluates none of its entries.
                        if projection.iter().any(is_star) {
                            named
                        } else {
                            super::post_process::read_evaluated_values(named)
                        }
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
        // The outer query reads a set operation by the row keys of its
        // branches, so a join branch takes its output names too.
        SqlPlan::Union { inputs, distinct } => SqlPlan::Union {
            inputs: inputs.into_iter().map(rekey_branch).collect(),
            distinct,
        },
        SqlPlan::Intersect { left, right, all } => SqlPlan::Intersect {
            left: Box::new(rekey_branch(*left)),
            right: Box::new(rekey_branch(*right)),
            all,
        },
        SqlPlan::Except { left, right, all } => SqlPlan::Except {
            left: Box::new(rekey_branch(*left)),
            right: Box::new(rekey_branch(*right)),
            all,
        },
        other => other,
    }
}

/// [`rekey_join_output`] for one branch of a set operation. A branch pairs
/// its columns by position, so a join that emits two columns of one name
/// keeps its qualified keys: one bare key holds one of the two values.
fn rekey_branch(branch: SqlPlan) -> SqlPlan {
    let projection = match &branch {
        SqlPlan::Join { projection, .. } => projection,
        SqlPlan::Subquery {
            input, projection, ..
        } => match input.as_ref() {
            SqlPlan::Join {
                projection: joined, ..
            } if projection.is_empty() => joined,
            _ => projection,
        },
        SqlPlan::LateralTopK(LateralTopKPlan { projection, .. })
        | SqlPlan::LateralLoop(LateralLoopPlan { projection, .. }) => projection,
        _ => return rekey_join_output(branch),
    };
    let mut names = std::collections::HashSet::with_capacity(projection.len());
    if projection
        .iter()
        .filter_map(output_name)
        .all(|name| names.insert(name))
    {
        rekey_join_output(branch)
    } else {
        branch
    }
}

/// The bare name `item` emits. `None` for a star.
fn output_name(item: &Projection) -> Option<&str> {
    match item {
        Projection::Column(qualified) => Some(
            qualified
                .rsplit_once('.')
                .map_or(qualified, |(_, name)| name),
        ),
        Projection::Computed { alias, .. } | Projection::CpComputed { alias, .. } => Some(alias),
        Projection::Star | Projection::QualifiedStar(_) => None,
    }
}

/// The body of a CTE, a derived table or a set operation branch with its star
/// of one join side emitted under the side's bare column names.
///
/// `SELECT y.* FROM x JOIN y ...` keeps each field under `y.column`, while
/// the outer query reads `column`. The body projects [`bare_side_star`] in
/// place of the star, in the join itself or in the tail over it. A body with
/// a second star, a `*`, or an entry the Control Plane computes keeps its
/// projection.
pub fn side_star_body(body: &SqlPlan) -> Option<SqlPlan> {
    let mut body = body.clone();
    let projection = match &mut body {
        SqlPlan::Join { projection, .. } => projection,
        SqlPlan::Subquery {
            input, projection, ..
        } => {
            let SqlPlan::Join {
                projection: joined, ..
            } = input.as_ref()
            else {
                return None;
            };
            // An empty tail projection passes the join's own columns through.
            // A join with a star evaluates none of its entries.
            if projection.is_empty() {
                projection.clone_from(joined);
            }
            projection
        }
        _ => return None,
    };
    let mut side = None;
    for item in projection {
        match item {
            Projection::QualifiedStar(name) if side.is_none() => {
                let star = bare_side_star(name);
                side = Some(std::mem::replace(item, star));
            }
            // A body inlined into another one already holds its bare star.
            Projection::Computed {
                expr: SqlExpr::Column { name, .. },
                alias,
            } if name == "*" && alias == "*" => {
                if side.is_some() {
                    return None;
                }
                side = Some(item.clone());
            }
            Projection::Column(_) | Projection::Computed { .. } => {}
            Projection::Star | Projection::QualifiedStar(_) | Projection::CpComputed { .. } => {
                return None;
            }
        }
    }
    side.map(|_| body)
}

/// The entries of `body`'s SELECT list, for a body [`side_star_body`] renamed.
pub fn side_star_entries(body: &mut SqlPlan) -> &mut [Projection] {
    match body {
        SqlPlan::Join { projection, .. } | SqlPlan::Subquery { projection, .. } => projection,
        _ => &mut [],
    }
}

/// Every field of the join side `side`, under its bare name: the renamed
/// column `side.* AS *`, which no SELECT list spells.
fn bare_side_star(side: &str) -> Projection {
    Projection::Computed {
        expr: SqlExpr::Column {
            table: Some(side.to_string()),
            name: "*".to_string(),
        },
        alias: "*".to_string(),
    }
}

/// `projection` with each star [`side_star_body`] renamed written back as
/// the star it stands for, for a reader that expands stars.
pub fn with_side_stars(projection: &[Projection]) -> std::borrow::Cow<'_, [Projection]> {
    let side_of = |item: &Projection| match item {
        Projection::Computed {
            expr:
                SqlExpr::Column {
                    table: Some(side),
                    name,
                },
            alias,
        } if name == "*" && alias == "*" => Some(side.clone()),
        _ => None,
    };
    if !projection.iter().any(|item| side_of(item).is_some()) {
        return std::borrow::Cow::Borrowed(projection);
    }
    projection
        .iter()
        .map(|item| side_of(item).map_or_else(|| item.clone(), Projection::QualifiedStar))
        .collect()
}

fn is_star(item: &Projection) -> bool {
    matches!(item, Projection::Star | Projection::QualifiedStar(_))
}

/// Whether `projection` names an output column beside its stars.
fn holds_named_entry(projection: &[Projection]) -> bool {
    projection.iter().any(|p| !is_star(p))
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
