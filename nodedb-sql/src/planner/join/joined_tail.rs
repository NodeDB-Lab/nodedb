// SPDX-License-Identifier: Apache-2.0

//! The SELECT body's clauses over a join's merged rows.
//!
//! A join chain, a LATERAL join, or both emit merged rows keyed
//! `qualifier.column`. WHERE subqueries become semi, anti or cross joins over
//! those rows. The rest of WHERE, the SELECT list, DISTINCT, DISTINCT ON,
//! GROUP BY and aggregates read them. A SELECT-list scalar subquery joins
//! above the rows WHERE keeps, or above the groups of a grouped query. A
//! join holds its own filters and SELECT list. Any other plan takes a tail
//! that applies them.

use sqlparser::ast::{self, Select};

use super::distinct_on::{DistinctOn, SelectDistinct, plan_distinct_on, select_distinct};
use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::planner::lateral::lateral_star::NarrowedLaterals;
use crate::planner::subquery::{SelectListQuery, SelectListScalars, extract_select_list_scalars};
use crate::resolver::columns::{ColumnNaming, TableScope};
use crate::types::*;

/// A SELECT body over the merged rows of `plan`.
pub(crate) struct JoinedSelect<'a> {
    pub select: &'a Select,
    /// The join chain the FROM clause plans to.
    pub plan: SqlPlan,
    /// The FROM scope, naming fields by their merged-row qualifier.
    pub scope: &'a TableScope,
    pub catalog: &'a dyn SqlCatalog,
    pub functions: &'a FunctionRegistry,
    pub temporal: crate::TemporalScope,
    /// The query's ORDER BY, which DISTINCT ON ranks each group's rows by.
    pub order_by: Option<&'a ast::OrderBy>,
}

/// Apply the SELECT body's clauses to the merged rows of `joined.plan`.
pub(crate) fn finish_joined_select(joined: JoinedSelect<'_>) -> Result<SqlPlan> {
    let JoinedSelect {
        select,
        plan,
        scope,
        catalog,
        functions,
        temporal,
        order_by,
    } = joined;
    // The rest of WHERE resolves a scalar subquery's value by its name.
    let (subquery_joins, effective_where, where_scope, where_scalars) = match &select.selection {
        Some(expr) => {
            let extraction = crate::planner::subquery::extract_subqueries(
                expr, scope, catalog, functions, temporal,
            )?;
            (
                extraction.joins,
                extraction.remaining_where,
                extraction.where_scope,
                extraction.scalar_count,
            )
        }
        None => (Vec::new(), None, scope.clone(), 0),
    };
    // A scalar subquery in the SELECT list joins above the rows WHERE keeps.
    // Each item reads its value by the working qualifier `item_scope` adds.
    let mut select_scalars = extract_select_list_scalars(SelectListQuery {
        items: &select.projection,
        outer: scope,
        first_index: where_scalars,
        catalog,
        functions,
        temporal,
    })?;
    let item_scope = match &select_scalars {
        Some(scalars) => scalars.item_scope(scope)?,
        None => scope.clone(),
    };
    let items = match &select_scalars {
        Some(scalars) => scalars.items.as_slice(),
        None => select.projection.as_slice(),
    };
    let projection = crate::planner::cp_projection::cp_entries_over_merged_rows(
        crate::planner::window::convert_windowed_projection(items, &item_scope)?,
    );
    let window_select;
    let window_source = match &select_scalars {
        Some(scalars) => {
            window_select = crate::planner::select::with_projection(select, scalars.items.clone());
            &window_select
        }
        None => select,
    };
    let window_functions =
        crate::planner::window::extract_window_functions(window_source, functions, &item_scope)?;
    let filters = match &effective_where {
        Some(expr) => crate::planner::select::convert_where_to_filters_with_catalog(
            expr,
            &where_scope,
            catalog,
        )?,
        None => Vec::new(),
    };
    // A WHERE conjunct that reads no scalar subquery's value holds on the
    // joined FROM rows, below every subquery join. The joins, and a scalar
    // left join's per-row cardinality check, then see only the rows it
    // keeps. The conjuncts that read a scalar value apply after every join.
    let (plan, filters) = if subquery_joins.is_empty() {
        (plan, filters)
    } else {
        let (outer_only, reading) = crate::planner::select::split_scalar_reading_filters(filters);
        (with_filters(plan, outer_only), reading)
    };
    let plan =
        crate::planner::select::wrap_subquery_joins_filtered(plan, subquery_joins, Vec::new());

    if crate::planner::select::has_aggregation(select, functions) {
        if !window_functions.is_empty() {
            return Err(SqlError::FeatureNotSupported {
                detail: "window functions with GROUP BY or aggregates on joined tables are not supported".into(),
            });
        }
        // The WHERE predicates filter the joined rows before grouping. Pass
        // `order_by` so PK-dependent ORDER BY columns expand `group_by`.
        let first_having_index =
            where_scalars + select_scalars.as_ref().map_or(0, SelectListScalars::count);
        // The value a scalar inside an aggregate call holds joins to the rows
        // the aggregate reads.
        let argument_joins = select_scalars
            .as_mut()
            .map_or_else(Vec::new, |s| std::mem::take(&mut s.input_joins));
        let input = crate::planner::select::wrap_subquery_joins_filtered(
            with_filters(plan, filters),
            argument_joins,
            Vec::new(),
        );
        // The groups plan with NULL in each scalar's place. The scalars join
        // above the groups.
        let grouped_select;
        let agg_select = match &select_scalars {
            Some(scalars) => {
                grouped_select =
                    crate::planner::select::with_projection(select, scalars.null_items.clone());
                &grouped_select
            }
            None => select,
        };
        let clauses = crate::planner::aggregate_clauses::plan_aggregate_clauses_with_having(
            agg_select,
            order_by,
            &[],
            &item_scope,
            catalog,
            &temporal,
            functions,
            first_having_index,
        )?;
        let mut aggregate = SqlPlan::Aggregate {
            input: Box::new(input),
            group_by: clauses.group_by,
            group_by_aliases: clauses.group_by_aliases,
            output_order: clauses.output_order,
            aggregates: clauses.aggregates,
            having: clauses.having,
            limit: crate::planner::aggregate::AGGREGATE_NO_LIMIT,
            grouping_sets: clauses.grouping_sets,
            sort_keys: Vec::new(),
        };
        let having_joins = clauses.having_joins;
        let having_filters = clauses.having_filters;
        let grouped = if select_scalars.is_some() || !having_joins.is_empty() {
            // The group rows key each field by bare column name.
            let scalars = select_scalars
                .unwrap_or_else(|| SelectListScalars::without_scalars(&select.projection));
            crate::planner::group_pk_dep::expand_scalar_outer_deps(
                &mut aggregate,
                &having_joins,
                scope,
                &temporal,
            );
            crate::planner::group_pk_dep::expand_scalar_outer_deps(
                &mut aggregate,
                &scalars.joins,
                scope,
                &temporal,
            );
            crate::planner::select::plan_grouped_scalars(crate::planner::select::GroupedScalars {
                grouped: aggregate,
                scalars,
                having_joins,
                having_filters,
                order_by,
                distinct: select_distinct(select)?,
                functions,
                scope: &scope.clone().with_column_naming(ColumnNaming::OutputRow),
            })?
        } else {
            aggregate
        };
        return Ok(grouped);
    }

    // Every WHERE conjunct holds below the SELECT-list scalar joins, so a
    // scalar left join's per-row cardinality check sees only the rows WHERE
    // keeps.
    let (plan, filters) = match select_scalars {
        Some(scalars) => (
            crate::planner::select::wrap_subquery_joins_filtered(
                with_filters(plan, filters),
                scalars.joins,
                Vec::new(),
            ),
            Vec::new(),
        ),
        None => (plan, filters),
    };

    // A tail names the columns a lateral relation exposes, so no star reads
    // another stored field of it. A star over closed relations lists its
    // columns from the catalog and needs no tail.
    let distinct = select_distinct(select)?;
    let laterals = NarrowedLaterals::of_plan(&plan, &select.from, scope);
    let in_tail = laterals.read_from_rows(&projection)
        || !matches!(distinct, SelectDistinct::None)
        || !window_functions.is_empty();
    // A star beside an evaluated entry also takes a tail, so it lists the
    // same columns.
    let tail = in_tail || crate::planner::cp_projection::star_beside_evaluated(&projection);
    let projection = if tail {
        laterals.list_columns(projection)
    } else {
        projection
    };
    match distinct {
        SelectDistinct::None => Ok(with_select_list(
            plan,
            SelectList {
                projection,
                window_functions,
                filters,
                distinct: false,
                in_tail,
            },
        )),
        SelectDistinct::All => Ok(with_select_list(
            plan,
            SelectList {
                projection,
                window_functions,
                filters,
                distinct: true,
                in_tail,
            },
        )),
        SelectDistinct::On(on) => {
            if !window_functions.is_empty() {
                return Err(SqlError::FeatureNotSupported {
                    detail: "window functions with DISTINCT ON on joined tables are not supported"
                        .into(),
                });
            }
            plan_distinct_on(DistinctOn {
                input: plan,
                filters,
                projection,
                on,
                order_by,
                scope: &item_scope,
            })
        }
    }
}

/// `plan` with `filters` applied to its rows. A join holds them itself.
pub(crate) fn with_filters(mut plan: SqlPlan, filters: Vec<Filter>) -> SqlPlan {
    if filters.is_empty() {
        return plan;
    }
    if let SqlPlan::Join {
        filters: own_filters,
        ..
    } = &mut plan
    {
        own_filters.extend(filters);
        return plan;
    }
    SqlPlan::Subquery {
        input: Box::new(plan),
        filters,
        projection: Vec::new(),
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        offset: 0,
        distinct: false,
        limit: None,
    }
}

/// The clauses a SELECT without aggregates applies to its merged rows.
struct SelectList {
    projection: Vec<Projection>,
    window_functions: Vec<WindowSpec>,
    filters: Vec<Filter>,
    distinct: bool,
    /// Whether a tail projects the list even over a join.
    in_tail: bool,
}

/// `plan` with the clauses of `list` applied. A join holds the SELECT list
/// itself, unless the list holds a star beside an evaluated entry or asks
/// for a tail. Such a list, and any plan other than a join, take a tail.
fn with_select_list(mut plan: SqlPlan, list: SelectList) -> SqlPlan {
    let SelectList {
        projection,
        window_functions,
        filters,
        distinct,
        in_tail,
    } = list;
    if !in_tail
        && !crate::planner::cp_projection::star_beside_evaluated(&projection)
        && let SqlPlan::Join {
            projection: own_projection,
            filters: own_filters,
            ..
        } = &mut plan
    {
        *own_projection = projection;
        own_filters.extend(filters);
        return plan;
    }
    SqlPlan::Subquery {
        input: Box::new(plan),
        filters,
        projection,
        window_functions,
        sort_keys: Vec::new(),
        offset: 0,
        distinct,
        limit: None,
    }
}

#[cfg(test)]
mod tests {
    use sqlparser::ast::Statement;

    use crate::functions::registry::FunctionRegistry;
    use crate::parser::statement::parse_sql;
    use crate::planner::select::plan_query;
    use crate::types::*;

    struct JoinWindowCatalog;

    impl SqlCatalog for JoinWindowCatalog {
        fn get_collection(
            &self,
            _: nodedb_types::DatabaseId,
            name: &str,
        ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
            match name {
                "a" | "b" => Ok(Some(CollectionInfo {
                    name: name.into(),
                    engine: EngineType::DocumentSchemaless,
                    columns: Vec::new(),
                    primary_key: Some("id".into()),
                    has_auto_tier: false,
                    indexes: Vec::new(),
                    bitemporal: false,
                    primary: nodedb_types::PrimaryEngine::Document,
                    vector_primary: None,
                    partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
                    open_schema: CollectionInfo::open_schema_for(EngineType::DocumentSchemaless),
                    text_indexes: None,
                    vector_indexes: None,
                })),
                _ => Ok(None),
            }
        }
    }

    fn plan(sql: &str) -> SqlPlan {
        let mut stmts = parse_sql(sql).expect("sql parses");
        let Statement::Query(query) = stmts.remove(0) else {
            panic!("expected query");
        };
        plan_query(
            &query,
            &JoinWindowCatalog,
            &FunctionRegistry::new(),
            crate::temporal::TemporalScope::default(),
        )
        .expect("plan succeeds")
    }

    #[test]
    fn join_with_row_number_window_wraps_in_subquery() {
        let p = plan(
            "SELECT a.id, row_number() OVER (ORDER BY a.id) AS rn FROM a JOIN b ON b.id = a.b_id",
        );
        let SqlPlan::Subquery {
            input,
            window_functions,
            projection,
            ..
        } = p
        else {
            panic!("expected Subquery wrapping Join, got {p:?}");
        };
        assert!(matches!(*input, SqlPlan::Join { .. }));
        assert_eq!(window_functions.len(), 1);
        assert_eq!(window_functions[0].alias, "rn");
        assert_eq!(projection.len(), 2);
    }

    #[test]
    fn left_join_with_sum_window_wraps_in_subquery() {
        let p = plan(
            "SELECT a.id, sum(a.total) OVER (ORDER BY a.id) AS running_total \
             FROM a LEFT JOIN b ON b.id = a.b_id",
        );
        let SqlPlan::Subquery {
            input,
            window_functions,
            ..
        } = p
        else {
            panic!("expected Subquery wrapping Join, got {p:?}");
        };
        assert!(matches!(
            *input,
            SqlPlan::Join {
                join_type: JoinType::Left,
                ..
            }
        ));
        assert_eq!(window_functions.len(), 1);
        assert_eq!(window_functions[0].alias, "running_total");
    }

    fn plan_err(sql: &str) -> crate::error::SqlError {
        let mut stmts = parse_sql(sql).expect("sql parses");
        let Statement::Query(query) = stmts.remove(0) else {
            panic!("expected query");
        };
        plan_query(
            &query,
            &JoinWindowCatalog,
            &FunctionRegistry::new(),
            crate::temporal::TemporalScope::default(),
        )
        .expect_err("plan should fail")
    }

    #[test]
    fn join_with_group_by_and_window_returns_feature_not_supported() {
        let err = plan_err(
            "SELECT a.id, row_number() OVER (ORDER BY a.id) AS rn \
             FROM a JOIN b ON b.id = a.b_id GROUP BY a.id",
        );
        assert!(
            matches!(err, crate::error::SqlError::FeatureNotSupported { .. }),
            "expected FeatureNotSupported, got {err:?}"
        );
    }

    #[test]
    fn join_with_distinct_on_and_window_returns_feature_not_supported() {
        let err = plan_err(
            "SELECT DISTINCT ON (a.id) a.id, row_number() OVER (ORDER BY a.id) AS rn \
             FROM a JOIN b ON b.id = a.b_id ORDER BY a.id",
        );
        assert!(
            matches!(err, crate::error::SqlError::FeatureNotSupported { .. }),
            "expected FeatureNotSupported, got {err:?}"
        );
    }

    #[test]
    fn lateral_with_select_list_scalar_subquery_joins_scalar_over_lateral() {
        let p = plan(
            "SELECT x.id, l.v, (SELECT count(*) FROM a) AS cnt \
             FROM a x, LATERAL (SELECT y.n AS v FROM b y WHERE y.id = x.id ORDER BY y.n DESC LIMIT 1) l",
        );
        let SqlPlan::Join {
            left,
            join_type: JoinType::ScalarCross,
            projection,
            ..
        } = p
        else {
            panic!("expected ScalarCross Join over LateralTopK, got {p:?}");
        };
        assert!(matches!(*left, SqlPlan::LateralTopK(_)), "got {left:?}");
        assert_eq!(projection.len(), 3);
    }

    #[test]
    fn lateral_with_correlated_select_scalar_subquery_plans_scalar_left() {
        let p = plan(
            "SELECT x.id, l.v, (SELECT count(*) FROM b y WHERE y.id = x.id) AS cnt \
             FROM a x, LATERAL (SELECT z.n AS v FROM b z WHERE z.n >= x.n) l",
        );
        let SqlPlan::Join {
            left,
            join_type: JoinType::ScalarLeft,
            ..
        } = p
        else {
            panic!("expected ScalarLeft Join over LateralLoop, got {p:?}");
        };
        assert!(matches!(*left, SqlPlan::LateralLoop(_)), "got {left:?}");
    }

    #[test]
    fn lateral_with_having_scalar_subquery_routes_through_grouped_scalars() {
        let p = plan(
            "SELECT x.k, sum(l.v) \
             FROM a x, LATERAL (SELECT y.n AS v FROM b y WHERE y.id = x.id ORDER BY y.n DESC LIMIT 2) l \
             GROUP BY x.k \
             HAVING sum(l.v) > (SELECT min(n) FROM a)",
        );
        let SqlPlan::Subquery {
            input, projection, ..
        } = p
        else {
            panic!("expected Subquery tail over grouped scalar join, got {p:?}");
        };
        assert_eq!(projection.len(), 2);
        let SqlPlan::Join {
            left,
            join_type: JoinType::ScalarCross,
            filters,
            ..
        } = *input
        else {
            panic!("expected ScalarCross Join for HAVING scalar, got {input:?}");
        };
        assert!(!filters.is_empty(), "expected HAVING scalar filter on join");
        assert!(matches!(*left, SqlPlan::Aggregate { .. }), "got {left:?}");
    }

    #[test]
    fn lateral_with_grouped_select_and_having_scalar_subqueries_plans() {
        let p = plan(
            "SELECT x.k, sum(l.v), (SELECT count(*) FROM a) AS total \
             FROM a x, LATERAL (SELECT y.n AS v FROM b y WHERE y.id = x.id) l \
             GROUP BY x.k \
             HAVING sum(l.v) > (SELECT min(n) FROM a)",
        );
        let SqlPlan::Subquery {
            input, projection, ..
        } = p
        else {
            panic!("expected Subquery tail, got {p:?}");
        };
        assert_eq!(projection.len(), 3);
        assert!(
            matches!(
                *input,
                SqlPlan::Join {
                    join_type: JoinType::ScalarCross,
                    ..
                }
            ),
            "expected ScalarCross Join, got {input:?}"
        );
    }
}
