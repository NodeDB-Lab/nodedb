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
        surrogate_assigner: crate::control::planner::sql_plan_convert::test_support::test_assigner(
        ),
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
