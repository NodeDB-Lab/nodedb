// SPDX-License-Identifier: Apache-2.0

//! Scalar subqueries in the SELECT list of a grouped query.
//!
//! The groups plan first, with NULL in each scalar's place. Each scalar then
//! joins above the grouped plan, so it evaluates once per group, after the
//! aggregates. A correlation key reads a GROUP BY key of the group rows, so
//! a scalar that reads an ungrouped outer column is SQLSTATE `42803`. A tail
//! over the joined group rows sorts them, removes duplicates for DISTINCT or
//! keeps the first row per DISTINCT ON key, and projects the SELECT list.

use sqlparser::ast;

use nodedb_query::working_field::WORKING_FIELD_MARK;

use super::order_by::group_row_exprs;
use super::post_process::read_evaluated_values;
use super::subquery_wrap::wrap_subquery_joins_filtered;
use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::parser::normalize::normalize_ident;
use crate::planner::aggregate_cp_wrap::{group_row_column, group_row_expr, group_row_projection};
use crate::planner::column_qualifiers::rename_bare_column;
use crate::planner::join::distinct_on::{FirstRowPerGroup, SelectDistinct, first_row_per_group};
use crate::planner::sort::{sort_ascending, sort_nulls_first};
use crate::planner::subquery::{SelectListScalars, SubqueryJoin};
use crate::resolver::columns::TableScope;
use crate::types::{
    AggregateExpr, Filter, FilterExpr, Projection, SortKey, SqlExpr, SqlPlan, TimeseriesAggOutput,
};

/// A grouped query whose SELECT list or HAVING clause holds scalar/quantified
/// subqueries evaluated per finalized group row.
pub(crate) struct GroupedScalars<'a> {
    /// The grouped plan: an `Aggregate`, or an aggregating timeseries scan.
    /// It plans its groups from the SELECT list with NULL for each scalar.
    pub grouped: SqlPlan,
    pub scalars: SelectListScalars,
    /// Post-aggregate subquery joins split out from `HAVING`.
    pub having_joins: Vec<SubqueryJoin>,
    /// Post-aggregate `HAVING` predicates evaluated after `having_joins`.
    pub having_filters: Vec<Filter>,
    /// The query's ORDER BY. The tail sorts the group rows by it.
    pub order_by: Option<&'a ast::OrderBy>,
    pub distinct: SelectDistinct<'a>,
    pub functions: &'a FunctionRegistry,
    /// The scope the SELECT resolved against, in the naming ORDER BY reads
    /// the group rows in.
    pub scope: &'a TableScope,
}

/// The tail that joins each scalar above the groups of `args.grouped` and
/// projects the SELECT list over the joined group rows.
///
/// The tail holds the query's ORDER BY. LIMIT and OFFSET land on it after
/// it returns, so they cut the sorted rows.
pub(crate) fn plan_grouped_scalars(args: GroupedScalars<'_>) -> Result<SqlPlan> {
    let GroupedScalars {
        mut grouped,
        scalars,
        having_joins,
        having_filters,
        order_by,
        distinct,
        functions,
        scope,
    } = args;
    let item_scope = scalars.item_scope(scope)?;
    let projection = group_row_projection(&grouped, &scalars.items, functions, &item_scope)?;
    let mut keys = GroupRowKeys::new(&grouped, &scalars, &projection, functions, &item_scope)?;
    let sort_keys = match order_by {
        Some(order_by) => keys.sort_keys(&grouped, order_by)?,
        None => Vec::new(),
    };
    let on_keys = match distinct {
        SelectDistinct::On(on) => Some(
            on.iter()
                .map(|expr| keys.key(&grouped, expr))
                .collect::<Result<Vec<_>>>()?,
        ),
        SelectDistinct::None | SelectDistinct::All => None,
    };
    keys.write_back(&mut grouped)?;
    let having_joins = having_joins
        .into_iter()
        .map(|join| keyed_on_group_rows(join, &grouped))
        .collect::<Result<Vec<_>>>()?;
    let having_filters = having_filters
        .into_iter()
        .map(|filter| filter_over_group_rows(&grouped, filter))
        .collect::<Result<Vec<_>>>()?;
    let select_joins = scalars
        .joins
        .into_iter()
        .map(|join| keyed_on_group_rows(join, &grouped))
        .collect::<Result<Vec<_>>>()?;
    let after_having = wrap_subquery_joins_filtered(grouped, having_joins, having_filters);
    let joined = wrap_subquery_joins_filtered(after_having, select_joins, Vec::new());
    match on_keys {
        Some(on_keys) => first_joined_group_rows(joined, projection, on_keys, sort_keys),
        None => Ok(SqlPlan::Subquery {
            input: Box::new(joined),
            filters: Vec::new(),
            projection,
            window_functions: Vec::new(),
            sort_keys,
            offset: 0,
            distinct: matches!(distinct, SelectDistinct::All),
            limit: None,
        }),
    }
}

/// The first joined group row of each `DISTINCT ON` key, in the order of
/// `sort_keys`. The kept rows sort by the same keys.
///
/// A tail over the joined rows evaluates the SELECT list, and each key under
/// a working name. The ranking then reads every key as one field of those
/// rows. A key that DISTINCT ON and ORDER BY both name reads one field, so
/// the two lists compare equal where they name the same value.
fn first_joined_group_rows(
    joined: SqlPlan,
    projection: Vec<Projection>,
    on_keys: Vec<SqlExpr>,
    sort_keys: Vec<SortKey>,
) -> Result<SqlPlan> {
    let mut fields = KeyFields::default();
    let partition_by = on_keys.into_iter().map(|expr| fields.field(expr)).collect();
    let order_by: Vec<SortKey> = sort_keys
        .into_iter()
        .map(|key| SortKey {
            expr: fields.field(key.expr),
            ..key
        })
        .collect();
    let mut evaluated = projection.clone();
    evaluated.extend(
        fields
            .entries
            .into_iter()
            .map(|(_, alias, expr)| Projection::Computed { expr, alias }),
    );
    let rows = SqlPlan::Subquery {
        input: Box::new(joined),
        filters: Vec::new(),
        projection: evaluated,
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        offset: 0,
        distinct: false,
        limit: None,
    };
    first_row_per_group(FirstRowPerGroup {
        input: rows,
        filters: Vec::new(),
        projection: read_evaluated_values(projection),
        partition_by,
        order_by: order_by.clone(),
        sort_keys: order_by,
    })
}

/// The working fields a `DISTINCT ON` ranking reads its keys from.
#[derive(Default)]
struct KeyFields {
    /// `(Debug rendering, working name, expression)` of each distinct key.
    entries: Vec<(String, String, SqlExpr)>,
}

impl KeyFields {
    /// The field the ranked rows carry `expr` under. An expression seen
    /// before reads the same field. `SqlExpr` has no `PartialEq`, so keys
    /// compare by their `Debug` rendering.
    fn field(&mut self, expr: SqlExpr) -> SqlExpr {
        let rendered = format!("{expr:?}");
        let name = match self.entries.iter().find(|(seen, _, _)| *seen == rendered) {
            Some((_, name, _)) => name.clone(),
            None => {
                let name = format!("{WORKING_FIELD_MARK}distinct_key_{}", self.entries.len());
                self.entries.push((rendered, name.clone(), expr));
                name
            }
        };
        SqlExpr::Column { table: None, name }
    }
}

/// `join` with each correlation key reading the GROUP BY key of the group
/// rows that carries the outer column. An outer column no GROUP BY key
/// carries has no value per group, the PostgreSQL grouping error.
fn keyed_on_group_rows(join: SubqueryJoin, grouped: &SqlPlan) -> Result<SubqueryJoin> {
    let SubqueryJoin {
        on,
        outer_fields,
        inner_plan,
        join_type,
        condition,
    } = join;
    let on = on
        .into_iter()
        .zip(&outer_fields)
        .map(
            |((_, inner), field)| match group_row_column(grouped, field)? {
                Some(row_name) => Ok((row_name, inner)),
                None => Err(SqlError::UngroupedColumn {
                    column: field.clone(),
                }),
            },
        )
        .collect::<Result<Vec<_>>>()?;
    let outer_fields = on.iter().map(|(outer, _)| outer.clone()).collect();
    Ok(SubqueryJoin {
        on,
        outer_fields,
        inner_plan,
        join_type,
        condition,
    })
}

/// Rename any aliased or computed GROUP BY column referenced by a post-aggregate
/// `HAVING` filter to the field name the finalized group rows actually carry.
fn filter_over_group_rows(grouped: &SqlPlan, filter: Filter) -> Result<Filter> {
    let rename_field = |field: String| -> Result<String> {
        match group_row_expr(
            grouped,
            SqlExpr::Column {
                table: None,
                name: field,
            },
        )? {
            SqlExpr::Column { name, .. } => Ok(name),
            other => Ok(format!("{other:?}")),
        }
    };
    let expr = match filter.expr {
        FilterExpr::Comparison { field, op, value } => FilterExpr::Comparison {
            field: rename_field(field)?,
            op,
            value,
        },
        FilterExpr::InList { field, values } => FilterExpr::InList {
            field: rename_field(field)?,
            values,
        },
        FilterExpr::Between { field, low, high } => FilterExpr::Between {
            field: rename_field(field)?,
            low,
            high,
        },
        FilterExpr::IsNull { field } => FilterExpr::IsNull {
            field: rename_field(field)?,
        },
        FilterExpr::IsNotNull { field } => FilterExpr::IsNotNull {
            field: rename_field(field)?,
        },
        FilterExpr::And(parts) => FilterExpr::And(
            parts
                .into_iter()
                .map(|part| filter_over_group_rows(grouped, part))
                .collect::<Result<_>>()?,
        ),
        FilterExpr::Or(parts) => FilterExpr::Or(
            parts
                .into_iter()
                .map(|part| filter_over_group_rows(grouped, part))
                .collect::<Result<_>>()?,
        ),
        FilterExpr::Not(inner) => {
            FilterExpr::Not(Box::new(filter_over_group_rows(grouped, *inner)?))
        }
        FilterExpr::Expr(sql_expr) => FilterExpr::Expr(group_row_expr(grouped, sql_expr)?),
    };
    Ok(Filter { expr })
}

/// ORDER BY and DISTINCT ON keys over the joined group rows.
struct GroupRowKeys<'a> {
    scalars: &'a SelectListScalars,
    /// The SELECT list over the joined group rows.
    projection: &'a [Projection],
    functions: &'a FunctionRegistry,
    scope: &'a TableScope,
    group_by: Vec<SqlExpr>,
    /// The grouped plan's aggregates, then each one only a key reads.
    aggregates: Vec<AggregateExpr>,
    /// How many aggregates the grouped plan computes.
    computed: usize,
}

impl<'a> GroupRowKeys<'a> {
    fn new(
        grouped: &SqlPlan,
        scalars: &'a SelectListScalars,
        projection: &'a [Projection],
        functions: &'a FunctionRegistry,
        scope: &'a TableScope,
    ) -> Result<Self> {
        let (aggregates, group_by) = grouped_lists(grouped)?;
        Ok(Self {
            scalars,
            projection,
            functions,
            scope,
            group_by,
            computed: aggregates.len(),
            aggregates,
        })
    }

    /// The sort keys of `order_by` over the joined group rows.
    fn sort_keys(&mut self, grouped: &SqlPlan, order_by: &ast::OrderBy) -> Result<Vec<SortKey>> {
        let ast::OrderByKind::Expressions(exprs) = &order_by.kind else {
            return Ok(Vec::new());
        };
        exprs
            .iter()
            .map(|key| {
                Ok(SortKey {
                    expr: self.key(grouped, &key.expr)?,
                    ascending: sort_ascending(&key.options)?,
                    nulls_first: sort_nulls_first(&key.options)?,
                })
            })
            .collect()
    }

    /// `expr` over the joined group rows.
    ///
    /// A key naming a scalar item by its alias reads the item's value. Any
    /// other key reads the group rows under their final names. An aggregate
    /// only the key reads joins the grouped plan's list under a working
    /// name, so the group rows carry it and no output column shows it.
    fn key(&mut self, grouped: &SqlPlan, expr: &ast::Expr) -> Result<SqlExpr> {
        if let Some(value) = scalar_item_value(expr, self.scalars, self.projection) {
            return Ok(value);
        }
        let before = self.aggregates.len();
        let mut over_groups = group_row_exprs(
            std::iter::once(expr),
            &mut self.aggregates,
            &self.group_by,
            &self.scalars.items,
            self.functions,
            self.scope,
        )?
        .pop()
        .ok_or_else(|| SqlError::Unsupported {
            detail: format!("the key `{expr}` reads no group row value"),
        })?;
        for index in before..self.aggregates.len() {
            let hidden = format!("{WORKING_FIELD_MARK}key_aggregate_{index}");
            let aggregate = &mut self.aggregates[index];
            rename_bare_column(&mut over_groups, &aggregate.alias, &hidden);
            aggregate.alias = hidden;
        }
        // The tail reads the group rows after each key takes its alias, so
        // a key column reads its final name.
        group_row_expr(grouped, over_groups)
    }

    /// Add each aggregate only a key reads to `grouped`, so its group rows
    /// carry it. A grouped timeseries scan also emits it as an output slot.
    fn write_back(self, grouped: &mut SqlPlan) -> Result<()> {
        if self.aggregates.len() == self.computed {
            return Ok(());
        }
        match grouped {
            SqlPlan::Aggregate { aggregates, .. } => *aggregates = self.aggregates,
            SqlPlan::TimeseriesScan(scan) => {
                scan.output.extend(
                    (scan.aggregates.len()..self.aggregates.len())
                        .map(TimeseriesAggOutput::Aggregate),
                );
                scan.aggregates = self.aggregates;
            }
            other => {
                return Err(SqlError::Unsupported {
                    detail: format!(
                        "a scalar subquery in the SELECT list of a grouped query planned as {}",
                        other.variant_name()
                    ),
                });
            }
        }
        Ok(())
    }
}

/// The aggregates and GROUP BY keys of a grouped plan.
fn grouped_lists(grouped: &SqlPlan) -> Result<(Vec<AggregateExpr>, Vec<SqlExpr>)> {
    match grouped {
        SqlPlan::Aggregate {
            aggregates,
            group_by,
            ..
        } => Ok((aggregates.clone(), group_by.clone())),
        SqlPlan::TimeseriesScan(scan) => Ok((scan.aggregates.clone(), scan.group_keys.clone())),
        other => Err(SqlError::Unsupported {
            detail: format!(
                "a scalar subquery in the SELECT list of a grouped query planned as {}",
                other.variant_name()
            ),
        }),
    }
}

/// The value a sort key reads when it names an item that holds a scalar
/// subquery by its alias: the item's expression over the joined group rows.
/// `None` for any other key.
fn scalar_item_value(
    key: &ast::Expr,
    scalars: &SelectListScalars,
    projection: &[Projection],
) -> Option<SqlExpr> {
    let ast::Expr::Identifier(ident) = key else {
        return None;
    };
    let name = normalize_ident(ident);
    if let Some(index) = crate::planner::subquery::parse_scalar_order_item_key(&name) {
        return match projection.get(index) {
            Some(Projection::Computed { expr, .. } | Projection::CpComputed { expr, .. }) => {
                Some(expr.clone())
            }
            _ => None,
        };
    }
    let names_scalar_item = scalars
        .items
        .iter()
        .zip(&scalars.null_items)
        .any(|(item, nulled)| {
            item != nulled
                && matches!(
                    item,
                    ast::SelectItem::ExprWithAlias { alias, .. } if normalize_ident(alias) == name
                )
        });
    if !names_scalar_item {
        return None;
    }
    projection.iter().find_map(|entry| match entry {
        Projection::Computed { expr, alias } | Projection::CpComputed { expr, alias }
            if *alias == name =>
        {
            Some(expr.clone())
        }
        Projection::Computed { .. }
        | Projection::CpComputed { .. }
        | Projection::Column(_)
        | Projection::Star
        | Projection::QualifiedStar(_) => None,
    })
}
