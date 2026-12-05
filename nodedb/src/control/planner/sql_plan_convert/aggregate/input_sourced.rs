// SPDX-License-Identifier: BUSL-1.1

//! Aggregate over an input-sourced body: a derived table, constant result, or
//! union that carries no routing collection. The body lowers to one physical
//! plan, a sharded body is gathered, and one coordinator-local `Aggregate`
//! task runs over the materialized rows.

use nodedb_sql::types::{
    AggregateExpr, Filter, LateralLoopPlan, LateralTopKPlan, SqlExpr, SqlPlan,
};

use crate::types::TenantId;
use nodedb_physical::physical_plan::*;
use nodedb_physical::physical_task::PhysicalTask;

use super::super::body::convert_body_to_single_plan;
use super::super::convert::ConvertContext;
use super::super::filter::serialize_filters;
use super::spec::{InputFieldNames, InputSourcedTaskParams, build_input_sourced_aggregate_task};

pub(super) struct InputSourcedAggregateParams<'a> {
    pub input: &'a SqlPlan,
    pub group_by: &'a [SqlExpr],
    pub aggregates: &'a [AggregateExpr],
    pub having: &'a [Filter],
    pub limit: usize,
    pub grouping_sets: Option<&'a [Vec<usize>]>,
    /// Post-aggregate sort keys, already lowered to bridge specs.
    pub sort_keys: Vec<SortKeySpec>,
    /// SELECT-list output alias of each GROUP BY key, parallel to `group_by`.
    pub group_by_aliases: &'a [Option<String>],
    pub tenant_id: TenantId,
    pub ctx: &'a ConvertContext,
}

/// Lower an aggregate whose input is a materialized relation.
///
/// The body lowers to ONE relation through `convert_body_to_single_plan`: a
/// set-operation body becomes a coordinator-resolved `SetOp`, and a sharded
/// body is wrapped in `Exchange{Gather}` so the coordinator resolves it to a
/// `ProviderScan` before the aggregate runs. The emitted task is
/// coordinator-local: an empty collection keeps it on the coordinator vshard
/// and `is_sharded_source` reports the `Some(input)` aggregate as
/// non-sharded, so it runs once and is never broadcast.
pub(super) fn convert_input_sourced_aggregate(
    p: InputSourcedAggregateParams<'_>,
) -> crate::Result<Vec<PhysicalTask>> {
    let InputSourcedAggregateParams {
        input,
        group_by,
        aggregates,
        having,
        limit,
        grouping_sets,
        sort_keys,
        group_by_aliases,
        tenant_id,
        ctx,
    } = p;

    // The body is ONE relation, already gathered when sharded, so the
    // aggregate observes the full union exactly once. A body homed on one
    // core (a timeseries or KV scan) is gathered from its owning vShard when
    // the coordinator materializes the input.
    let child = convert_body_to_single_plan(input, tenant_id, ctx)?;

    let having_bytes = serialize_filters(having)?;
    let grouping_sets = grouping_sets
        .unwrap_or(&[])
        .iter()
        .map(|set| set.iter().map(|&i| i as u32).collect())
        .collect();

    Ok(vec![build_input_sourced_aggregate_task(
        InputSourcedTaskParams {
            tenant_id,
            ctx,
            raw_collection: String::new(),
            child,
            group_by,
            aggregates,
            having_bytes,
            limit,
            grouping_sets,
            sort_keys,
            group_by_aliases,
            names: input_field_names(input),
        },
    )?])
}

/// How the rows `input` produces key their fields.
///
/// A join or a LATERAL join with no projection emits its merged rows, which
/// key every field `qualifier.column`. A tail with no projection over such a
/// body keeps those keys. Every other body emits rows keyed by output column
/// name.
fn input_field_names(input: &SqlPlan) -> InputFieldNames {
    if emits_merged_rows(input) {
        InputFieldNames::Qualified
    } else {
        InputFieldNames::Bare
    }
}

/// Whether `input` emits merged rows keyed `qualifier.column`.
fn emits_merged_rows(input: &SqlPlan) -> bool {
    if let SqlPlan::Join { projection, .. }
    | SqlPlan::LateralTopK(LateralTopKPlan { projection, .. })
    | SqlPlan::LateralLoop(LateralLoopPlan { projection, .. }) = input
    {
        return projection.is_empty();
    }
    if let SqlPlan::Subquery {
        input, projection, ..
    } = input
    {
        return projection.is_empty() && emits_merged_rows(input);
    }
    false
}

#[cfg(test)]
mod tests {
    use super::super::plan::{ConvertAggregateParams, convert_aggregate};
    use crate::bridge::envelope::PhysicalPlan;
    use crate::control::planner::sql_plan_convert::{ConvertContext, PlanningPurpose};
    use nodedb_physical::physical_plan::{ColumnarOp, DocumentOp, ExchangeOp, KvOp, QueryOp};
    use nodedb_sql::TemporalScope;
    use nodedb_sql::planner::aggregate::AGGREGATE_NO_LIMIT;
    use nodedb_sql::types::{
        AggregateExpr, EngineType, Projection, SortKey, SqlExpr, SqlPlan, SqlValue, WindowSpec,
    };

    fn ctx() -> ConvertContext {
        ConvertContext {
            purpose: PlanningPurpose::Execute,
            retention_registry: None,
            array_catalog: None,
            credentials: None,
            surrogate_assigner:
                crate::control::planner::sql_plan_convert::test_support::test_assigner(),
            bitemporal_retention_registry: None,
            max_vector_dim: 0,
            force_shuffle_join: false,
            shuffle_num_parts: 0,
            force_shuffle_agg: false,
            shuffle_agg_num_parts: 0,
            broadcast_threshold_bytes: 8 * 1024 * 1024,
            shuffle_agg_threshold: 10_000,
            prefetched: Default::default(),
            reads_txn_snapshot: false,
            database_id: crate::types::DatabaseId::DEFAULT,
            tenant_id: crate::types::TenantId::new(0),
        }
    }

    fn count_star() -> AggregateExpr {
        AggregateExpr {
            function: "count".into(),
            args: vec![SqlExpr::Wildcard],
            alias: "count(*)".into(),
            distinct: false,
            grouping_col_index: None,
            filter_text: None,
            arg_text: None,
        }
    }

    fn base_scan(engine: EngineType) -> SqlPlan {
        SqlPlan::Scan {
            collection: "u12".into(),
            alias: None,
            engine,
            filters: Vec::new(),
            projection: vec![Projection::Column("id".into())],
            sort_keys: Vec::new(),
            limit: None,
            offset: 0,
            distinct: false,
            window_functions: Vec::new(),
            temporal: TemporalScope::default(),
        }
    }

    fn convert_count(input: &SqlPlan) -> PhysicalPlan {
        let context = ctx();
        let mut tasks = convert_aggregate(ConvertAggregateParams {
            input,
            group_by: &[],
            aggregates: &[count_star()],
            having: &[],
            limit: AGGREGATE_NO_LIMIT,
            grouping_sets: None,
            sort_keys: &[],
            group_by_aliases: &[],
            tenant_id: crate::types::TenantId::new(1),
            ctx: &context,
        })
        .expect("aggregate converts");
        assert_eq!(tasks.len(), 1);
        tasks.pop().expect("one task").plan
    }

    fn unwrap_gather(plan: &PhysicalPlan) -> &PhysicalPlan {
        match plan {
            PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp { child, .. })) => child,
            other => other,
        }
    }

    #[test]
    fn plain_scan_uses_direct_per_shard_aggregate() {
        for engine in [
            EngineType::DocumentStrict,
            EngineType::DocumentSchemaless,
            EngineType::Columnar,
            EngineType::KeyValue,
        ] {
            let plan = convert_count(&base_scan(engine));
            assert!(
                matches!(
                    plan,
                    PhysicalPlan::Query(QueryOp::Aggregate { input: None, .. })
                ),
                "{engine:?} plain scan should aggregate directly, got {plan:?}"
            );
        }
    }

    #[test]
    fn scan_with_limit_offset_distinct_sort_window_or_computed_routes_through_input_plan() {
        let id_col = SqlExpr::Column {
            table: None,
            name: "id".into(),
        };
        let sort_key = SortKey {
            expr: id_col.clone(),
            ascending: true,
            nulls_first: false,
        };
        let window_spec = WindowSpec {
            function: "row_number".into(),
            args: Vec::new(),
            partition_by: Vec::new(),
            order_by: vec![sort_key.clone()],
            alias: "rn".into(),
            frame: Default::default(),
        };

        for engine in [
            EngineType::DocumentStrict,
            EngineType::DocumentSchemaless,
            EngineType::Columnar,
            EngineType::KeyValue,
        ] {
            let mut limited = base_scan(engine);
            if let SqlPlan::Scan { limit, .. } = &mut limited {
                *limit = Some(1);
            }
            let PhysicalPlan::Query(QueryOp::Aggregate {
                input: Some(child), ..
            }) = convert_count(&limited)
            else {
                panic!("{engine:?} LIMIT scan must lower as input-sourced aggregate");
            };
            match unwrap_gather(&child) {
                PhysicalPlan::Document(DocumentOp::Scan { limit: 1, .. })
                | PhysicalPlan::Columnar(ColumnarOp::Scan { limit: 1, .. })
                | PhysicalPlan::Kv(KvOp::Scan { count: 1, .. }) => {}
                other => panic!("{engine:?} expected limit=1 scan child, got {other:?}"),
            }

            let mut offset_scan = base_scan(engine);
            if let SqlPlan::Scan { offset, .. } = &mut offset_scan {
                *offset = 2;
            }
            assert!(
                matches!(
                    convert_count(&offset_scan),
                    PhysicalPlan::Query(QueryOp::Aggregate { input: Some(_), .. })
                ),
                "{engine:?} OFFSET scan must lower as input-sourced aggregate"
            );

            let mut distinct_scan = base_scan(engine);
            if let SqlPlan::Scan { distinct, .. } = &mut distinct_scan {
                *distinct = true;
            }
            assert!(
                matches!(
                    convert_count(&distinct_scan),
                    PhysicalPlan::Query(QueryOp::Aggregate { input: Some(_), .. })
                ),
                "{engine:?} DISTINCT scan must lower as input-sourced aggregate"
            );

            let mut sorted_scan = base_scan(engine);
            if let SqlPlan::Scan { sort_keys, .. } = &mut sorted_scan {
                *sort_keys = vec![sort_key.clone()];
            }
            assert!(
                matches!(
                    convert_count(&sorted_scan),
                    PhysicalPlan::Query(QueryOp::Aggregate { input: Some(_), .. })
                ),
                "{engine:?} ORDER BY scan must lower as input-sourced aggregate"
            );

            let mut windowed_scan = base_scan(engine);
            if let SqlPlan::Scan {
                window_functions, ..
            } = &mut windowed_scan
            {
                *window_functions = vec![window_spec.clone()];
            }
            assert!(
                matches!(
                    convert_count(&windowed_scan),
                    PhysicalPlan::Query(QueryOp::Aggregate { input: Some(_), .. })
                ),
                "{engine:?} window scan must lower as input-sourced aggregate"
            );

            let mut computed_scan = base_scan(engine);
            if let SqlPlan::Scan { projection, .. } = &mut computed_scan {
                *projection = vec![Projection::Computed {
                    expr: SqlExpr::Literal(SqlValue::Int(1)),
                    alias: "one".into(),
                }];
            }
            assert!(
                matches!(
                    convert_count(&computed_scan),
                    PhysicalPlan::Query(QueryOp::Aggregate { input: Some(_), .. })
                ),
                "{engine:?} computed projection scan must lower as input-sourced aggregate"
            );

            let mut cp_computed_scan = base_scan(engine);
            if let SqlPlan::Scan { projection, .. } = &mut cp_computed_scan {
                *projection = vec![Projection::CpComputed {
                    expr: id_col.clone(),
                    alias: "id_copy".into(),
                }];
            }
            assert!(
                matches!(
                    convert_count(&cp_computed_scan),
                    PhysicalPlan::Query(QueryOp::Aggregate { input: Some(_), .. })
                ),
                "{engine:?} cp_computed projection scan must lower as input-sourced aggregate"
            );
        }

        // Post-process tail preserves OFFSET/DISTINCT on columnar and KV.
        let mut distinct_col = base_scan(EngineType::Columnar);
        if let SqlPlan::Scan {
            distinct, offset, ..
        } = &mut distinct_col
        {
            *distinct = true;
            *offset = 1;
        }
        let PhysicalPlan::Query(QueryOp::Aggregate {
            input: Some(child), ..
        }) = convert_count(&distinct_col)
        else {
            panic!("expected input-sourced aggregate");
        };
        assert!(matches!(
            *child,
            PhysicalPlan::Query(QueryOp::PostProcess {
                distinct: true,
                offset: 1,
                ..
            })
        ));
    }
}
