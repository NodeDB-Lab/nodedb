use std::sync::{Arc, RwLock};

use nodedb_sql::types::{EngineType, JoinType};
use nodedb_sql::{TemporalScope, ValidTime};

use super::*;
use crate::control::planner::sql_plan_convert::{ConvertContext, PlanningPurpose};
use crate::control::security::credential::CredentialStore;
use crate::control::surrogate::SurrogateAssigner;
use crate::control::surrogate::registry::SurrogateRegistry;
use crate::control::surrogate::wal_appender::NoopWalAppender;
use crate::types::TenantId;

fn context() -> ConvertContext {
    let credentials = Arc::new(CredentialStore::new().expect("in-memory credential store"));
    ConvertContext {
        purpose: PlanningPurpose::Execute,
        retention_registry: None,
        array_catalog: None,
        credentials: None,
        surrogate_assigner: Arc::new(SurrogateAssigner::new(
            Arc::new(RwLock::new(SurrogateRegistry::new())),
            credentials,
            Arc::new(NoopWalAppender),
        )),
        bitemporal_retention_registry: None,
        max_vector_dim: 0,
        database_id: DatabaseId::DEFAULT,
        tenant_id: TenantId::new(1),
        force_shuffle_join: false,
        shuffle_num_parts: 0,
        force_shuffle_agg: false,
        shuffle_agg_num_parts: 0,
        broadcast_threshold_bytes: 0,
        shuffle_agg_threshold: 0,
        prefetched: Default::default(),
        reads_txn_snapshot: false,
    }
}

/// The join an equi-correlated LATERAL with no LIMIT lowers to. The
/// statement's one temporal scope sits on both sides.
fn lateral_join(valid_time: ValidTime) -> SqlPlan {
    let temporal = TemporalScope {
        valid_time,
        ..TemporalScope::default()
    };
    let scan = |name: &str| SqlPlan::Scan {
        collection: name.to_string(),
        alias: Some(name.to_string()),
        engine: EngineType::DocumentStrict,
        filters: Vec::new(),
        projection: Vec::new(),
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
        window_functions: Vec::new(),
        temporal,
    };
    SqlPlan::Join {
        left: Box::new(scan("outer_side")),
        right: Box::new(scan("inner_side")),
        on: vec![("outer_side.k".to_string(), "inner_side.k".to_string())],
        join_type: JoinType::Inner,
        condition: None,
        limit: None,
        projection: Vec::new(),
        filters: Vec::new(),
    }
}

/// The valid time the side's engine scan reads at.
fn side_valid_at(side: &Option<Box<PhysicalPlan>>) -> Option<i64> {
    let mut plan = side.as_deref().expect("a temporal side lowers to a child");
    if let PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp { child, .. })) = plan {
        plan = child.as_ref();
    }
    match plan {
        PhysicalPlan::Document(DocumentOp::Scan { valid_at_ms, .. }) => *valid_at_ms,
        other => panic!("expected a document scan, got {other:?}"),
    }
}

#[test]
fn both_sides_of_a_lowered_lateral_read_the_statement_valid_time() {
    let tasks = convert_one(
        &lateral_join(ValidTime::At(5)),
        TenantId::new(1),
        &context(),
    )
    .expect("a valid-time instant converts");
    let PhysicalPlan::Query(QueryOp::HashJoin {
        left_input,
        right_input,
        ..
    }) = &tasks[0].plan
    else {
        panic!("expected a hash join, got {:?}", tasks[0].plan);
    };
    assert_eq!(side_valid_at(left_input), Some(5));
    assert_eq!(side_valid_at(right_input), Some(5));
}

#[test]
fn a_lowered_lateral_refuses_a_valid_time_range() {
    let refused = convert_one(
        &lateral_join(ValidTime::Range(1, 5)),
        TenantId::new(1),
        &context(),
    );
    assert!(
        matches!(refused, Err(crate::Error::FeatureNotSupported { .. })),
        "{refused:?}"
    );
}

/// An equi-join of two plain scans, as `IN` / `NOT IN` subqueries lower.
fn equi_join(join_type: JoinType) -> SqlPlan {
    let SqlPlan::Join {
        left, right, on, ..
    } = lateral_join(ValidTime::Any)
    else {
        unreachable!("lateral_join builds a join")
    };
    SqlPlan::Join {
        left,
        right,
        on,
        join_type,
        condition: None,
        limit: None,
        projection: Vec::new(),
        filters: Vec::new(),
    }
}

/// Even with shuffle forced, `NOT IN` lowers to a plain hash join: the
/// resolver then gathers the whole build side onto the probe task, so
/// its NULL facts are global. `NOT EXISTS` still shuffles.
#[test]
fn not_in_never_shuffles() {
    let mut ctx = context();
    ctx.force_shuffle_join = true;
    let tasks = convert_one(&equi_join(JoinType::AntiNullAware), TenantId::new(1), &ctx)
        .expect("NOT IN converts");
    let PhysicalPlan::Query(QueryOp::HashJoin { join_type, .. }) = &tasks[0].plan else {
        panic!("expected a plain hash join, got {:?}", tasks[0].plan);
    };
    assert_eq!(join_type, "anti_null_aware");

    let tasks = convert_one(&equi_join(JoinType::Anti), TenantId::new(1), &ctx)
        .expect("NOT EXISTS converts");
    assert!(matches!(
        &tasks[0].plan,
        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
            mode: ExchangeMode::Shuffle { .. },
            ..
        }))
    ));
}

#[test]
fn shuffle_rejects_join_tail_semantics() {
    assert!(shuffle_supports_join_tail(&[], &[], &[], &[]));
    assert!(!shuffle_supports_join_tail(
        &[JoinProjection {
            source: "left.id".into(),
            output: "id".into(),
        }],
        &[],
        &[],
        &[],
    ));
    assert!(!shuffle_supports_join_tail(&[], &[1], &[], &[]));
    assert!(!shuffle_supports_join_tail(&[], &[], &[1], &[]));
    assert!(!shuffle_supports_join_tail(&[], &[], &[], &[1]));
}

fn scan_for_engine(collection: &str, engine: EngineType) -> SqlPlan {
    SqlPlan::Scan {
        collection: collection.to_string(),
        alias: Some(collection.to_string()),
        engine,
        filters: Vec::new(),
        projection: vec![nodedb_sql::types::Projection::Column("id".into())],
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
        window_functions: Vec::new(),
        temporal: nodedb_sql::TemporalScope::default(),
    }
}

fn unwrap_hash_join(plan: &PhysicalPlan) -> &QueryOp {
    let mut cur = plan;
    if let PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp { child, .. })) = cur {
        cur = child.as_ref();
    }
    match cur {
        PhysicalPlan::Query(op @ QueryOp::HashJoin { .. }) => op,
        other => panic!("expected HashJoin (possibly under Exchange), got {other:?}"),
    }
}

fn unwrap_broadcast(plan: &PhysicalPlan) -> &PhysicalPlan {
    match plan {
        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
            child,
            mode: ExchangeMode::Broadcast,
        })) => child.as_ref(),
        other => panic!("expected Exchange::Broadcast, got {other:?}"),
    }
}

#[test]
fn plain_in_subquery_scan_keeps_by_name_join_side() {
    for engine in [
        EngineType::DocumentStrict,
        EngineType::DocumentSchemaless,
        EngineType::Columnar,
        EngineType::KeyValue,
    ] {
        let join = SqlPlan::Join {
            left: Box::new(scan_for_engine("outer_t", engine)),
            right: Box::new(scan_for_engine("inner_t", engine)),
            on: vec![("id".into(), "id".into())],
            join_type: JoinType::Semi,
            condition: None,
            limit: None,
            projection: Vec::new(),
            filters: Vec::new(),
        };
        let tasks = convert_one(&join, TenantId::new(1), &context()).expect("converts");
        let QueryOp::HashJoin {
            left_collection,
            right_collection,
            left_input,
            right_input,
            ..
        } = unwrap_hash_join(&tasks[0].plan)
        else {
            unreachable!()
        };
        assert!(left_input.is_none(), "{engine:?}");
        assert!(right_input.is_none(), "{engine:?}");
        assert_eq!(left_collection.as_str(), "outer_t", "{engine:?}");
        assert_eq!(right_collection.as_str(), "inner_t", "{engine:?}");
    }
}

#[test]
fn bounded_sorted_distinct_and_computed_scan_sides_embed_into_hash_join() {
    use nodedb_sql::types::{
        CompareOp, Filter, FilterExpr, Projection, SortKey, SqlExpr, SqlValue, WindowSpec,
    };
    let n_col = SqlExpr::Column {
        table: None,
        name: "n".into(),
    };
    let sort_key = SortKey {
        expr: n_col.clone(),
        ascending: false,
        nulls_first: false,
    };
    let eq_filter = Filter {
        expr: FilterExpr::Comparison {
            field: "tag".into(),
            op: CompareOp::Eq,
            value: SqlValue::String("x".into()),
        },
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
        // 1. LIMIT 1 + single equality filter (verifies right_bitmap cleared too).
        let mut right_limited = scan_for_engine("w", engine);
        if let SqlPlan::Scan {
            filters,
            limit,
            sort_keys,
            ..
        } = &mut right_limited
        {
            *filters = vec![eq_filter.clone()];
            *limit = Some(1);
            *sort_keys = vec![sort_key.clone()];
        }
        let join = SqlPlan::Join {
            left: Box::new(scan_for_engine("w", EngineType::DocumentStrict)),
            right: Box::new(right_limited),
            on: vec![("id".into(), "id".into())],
            join_type: JoinType::AntiNullAware,
            condition: None,
            limit: None,
            projection: Vec::new(),
            filters: Vec::new(),
        };
        let tasks = convert_one(&join, TenantId::new(1), &context()).expect("converts");
        let QueryOp::HashJoin {
            left_collection,
            right_collection,
            left_input,
            right_input,
            right_bitmap,
            right_scan_filters,
            ..
        } = unwrap_hash_join(&tasks[0].plan)
        else {
            unreachable!()
        };
        assert!(left_input.is_none());
        assert_eq!(left_collection.as_str(), "w");
        assert!(
            right_collection.as_str().is_empty(),
            "{engine:?}: embedded side names no collection"
        );
        assert!(
            right_bitmap.is_none(),
            "{engine:?}: embedded side carries no bitmap hint"
        );
        assert!(right_scan_filters.is_empty());
        let embedded = unwrap_broadcast(
            right_input
                .as_deref()
                .expect("limited Scan must embed right_input"),
        );
        match embedded {
            PhysicalPlan::Document(DocumentOp::Scan {
                limit: 1,
                sort_keys,
                ..
            }) => assert_eq!(sort_keys.len(), 1),
            PhysicalPlan::Columnar(ColumnarOp::Scan {
                limit: 1,
                sort_keys,
                ..
            }) => assert_eq!(sort_keys.len(), 1),
            PhysicalPlan::Kv(KvOp::Scan {
                count: 1,
                sort_keys,
                ..
            }) => assert_eq!(sort_keys.len(), 1),
            other => panic!("{engine:?}: unexpected embedded plan {other:?}"),
        }

        // 2. OFFSET > 0 + DISTINCT + LIMIT 0 + window + aliased projection.
        for kind in ["limit_zero", "offset_distinct", "window", "computed"] {
            let mut side = scan_for_engine("w", engine);
            if let SqlPlan::Scan {
                limit,
                offset,
                distinct,
                window_functions,
                projection,
                ..
            } = &mut side
            {
                match kind {
                    "limit_zero" => *limit = Some(0),
                    "offset_distinct" => {
                        *offset = 2;
                        *distinct = true;
                    }
                    "window" => *window_functions = vec![window_spec.clone()],
                    "computed" => {
                        *projection = vec![Projection::Computed {
                            expr: n_col.clone(),
                            alias: "x".into(),
                        }];
                    }
                    _ => unreachable!(),
                }
            }
            let join = SqlPlan::Join {
                left: Box::new(scan_for_engine("outer_t", engine)),
                right: Box::new(side),
                on: vec![("id".into(), "id".into())],
                join_type: JoinType::Semi,
                condition: None,
                limit: None,
                projection: Vec::new(),
                filters: Vec::new(),
            };
            let tasks = convert_one(&join, TenantId::new(1), &context()).expect("converts");
            let QueryOp::HashJoin {
                right_collection,
                right_input,
                ..
            } = unwrap_hash_join(&tasks[0].plan)
            else {
                unreachable!()
            };
            assert!(right_collection.as_str().is_empty(), "{engine:?}/{kind}");
            assert!(right_input.is_some(), "{engine:?}/{kind}");
        }
    }

    // Verify Columnar/KV OFFSET+DISTINCT routes through embedded PostProcess.
    for engine in [EngineType::Columnar, EngineType::KeyValue] {
        let mut side = scan_for_engine("w", engine);
        if let SqlPlan::Scan {
            offset,
            distinct,
            limit,
            ..
        } = &mut side
        {
            *offset = 2;
            *distinct = true;
            *limit = Some(1);
        }
        let join = SqlPlan::Join {
            left: Box::new(scan_for_engine("outer_t", EngineType::DocumentStrict)),
            right: Box::new(side),
            on: vec![("id".into(), "id".into())],
            join_type: JoinType::Semi,
            condition: None,
            limit: None,
            projection: Vec::new(),
            filters: Vec::new(),
        };
        let tasks = convert_one(&join, TenantId::new(1), &context()).expect("converts");
        let QueryOp::HashJoin { right_input, .. } = unwrap_hash_join(&tasks[0].plan) else {
            unreachable!()
        };
        let embedded = unwrap_broadcast(right_input.as_deref().expect("embedded"));
        assert!(
            matches!(
                embedded,
                PhysicalPlan::Query(QueryOp::PostProcess {
                    offset: 2,
                    distinct: true,
                    limit: Some(1),
                    ..
                })
            ),
            "{engine:?}: expected PostProcess, got {embedded:?}"
        );
    }

    // Left side with LIMIT also embeds cleanly and clears left_collection + left_bitmap.
    let mut left_limited = scan_for_engine("outer_t", EngineType::DocumentStrict);
    if let SqlPlan::Scan { filters, limit, .. } = &mut left_limited {
        *filters = vec![eq_filter];
        *limit = Some(2);
    }
    let join = SqlPlan::Join {
        left: Box::new(left_limited),
        right: Box::new(scan_for_engine("w", EngineType::DocumentStrict)),
        on: vec![("id".into(), "id".into())],
        join_type: JoinType::Inner,
        condition: None,
        limit: None,
        projection: Vec::new(),
        filters: Vec::new(),
    };
    let tasks = convert_one(&join, TenantId::new(1), &context()).expect("converts");
    let QueryOp::HashJoin {
        left_collection,
        left_input,
        left_bitmap,
        left_scan_filters,
        ..
    } = unwrap_hash_join(&tasks[0].plan)
    else {
        unreachable!()
    };
    assert!(left_collection.as_str().is_empty());
    assert!(left_input.is_some());
    assert!(left_bitmap.is_none());
    assert!(left_scan_filters.is_empty());
}

#[test]
fn semi_join_with_aliased_column_or_distinct_computed_preserves_projection() {
    use nodedb_sql::types::{BinaryOp, Projection, SortKey, SqlExpr, SqlValue};

    let n_col = SqlExpr::Column {
        table: None,
        name: "n".into(),
    };
    let n_plus_one = SqlExpr::BinaryOp {
        left: Box::new(n_col.clone()),
        op: BinaryOp::Add,
        right: Box::new(SqlExpr::Literal(SqlValue::Int(1))),
    };
    let id_as_k = Projection::Computed {
        expr: SqlExpr::Column {
            table: None,
            name: "id".into(),
        },
        alias: "k".into(),
    };

    for engine in [
        EngineType::DocumentStrict,
        EngineType::DocumentSchemaless,
        EngineType::Columnar,
        EngineType::KeyValue,
    ] {
        for limited in [true, false] {
            let mut right = scan_for_engine("w", engine);
            if let SqlPlan::Scan {
                alias,
                projection,
                sort_keys,
                limit,
                ..
            } = &mut right
            {
                *alias = None;
                *projection = vec![id_as_k.clone()];
                if limited {
                    *limit = Some(1);
                    *sort_keys = vec![SortKey {
                        expr: n_col.clone(),
                        ascending: false,
                        nulls_first: false,
                    }];
                }
            }
            let join = SqlPlan::Join {
                left: Box::new(scan_for_engine("w", EngineType::DocumentStrict)),
                right: Box::new(right),
                on: vec![("id".into(), "k".into())],
                join_type: JoinType::Semi,
                condition: None,
                limit: None,
                projection: Vec::new(),
                filters: Vec::new(),
            };
            let tasks = convert_one(&join, TenantId::new(1), &context()).expect("converts");
            let QueryOp::HashJoin {
                on,
                right_collection,
                right_input,
                ..
            } = unwrap_hash_join(&tasks[0].plan)
            else {
                unreachable!()
            };
            assert_eq!(
                on.as_slice(),
                [("id".to_string(), "k".to_string())],
                "{engine:?}"
            );
            assert!(right_collection.as_str().is_empty(), "{engine:?}");
            let embedded = unwrap_broadcast(right_input.as_deref().expect("embedded"));
            match embedded {
                PhysicalPlan::Document(DocumentOp::Scan {
                    projection,
                    computed_columns,
                    ..
                }) => {
                    assert!(projection.is_empty());
                    assert!(!computed_columns.is_empty());
                }
                PhysicalPlan::Columnar(ColumnarOp::Scan {
                    computed_columns, ..
                })
                | PhysicalPlan::Kv(KvOp::Scan {
                    computed_columns, ..
                }) => assert!(!computed_columns.is_empty()),
                other => panic!("{engine:?}: unexpected embedded plan {other:?}"),
            }
        }

        let mut distinct_right = scan_for_engine("w", engine);
        if let SqlPlan::Scan {
            alias,
            projection,
            sort_keys,
            distinct,
            offset,
            limit,
            ..
        } = &mut distinct_right
        {
            *alias = None;
            *projection = vec![Projection::Computed {
                expr: n_plus_one.clone(),
                alias: "v".into(),
            }];
            *sort_keys = vec![SortKey {
                expr: n_plus_one.clone(),
                ascending: true,
                nulls_first: false,
            }];
            *distinct = true;
            *offset = 1;
            *limit = Some(1);
        }
        let join = SqlPlan::Join {
            left: Box::new(scan_for_engine("w", EngineType::DocumentStrict)),
            right: Box::new(distinct_right),
            on: vec![("n".into(), "v".into())],
            join_type: JoinType::Semi,
            condition: None,
            limit: None,
            projection: Vec::new(),
            filters: Vec::new(),
        };
        let tasks = convert_one(&join, TenantId::new(1), &context()).expect("converts");
        let QueryOp::HashJoin { right_input, .. } = unwrap_hash_join(&tasks[0].plan) else {
            unreachable!()
        };
        let embedded = unwrap_broadcast(right_input.as_deref().expect("embedded"));
        match (engine, embedded) {
            (
                EngineType::DocumentStrict | EngineType::DocumentSchemaless,
                PhysicalPlan::Document(DocumentOp::Scan {
                    distinct: true,
                    offset: 1,
                    limit: 1,
                    computed_columns,
                    ..
                }),
            ) => assert!(!computed_columns.is_empty()),
            (
                EngineType::Columnar | EngineType::KeyValue,
                PhysicalPlan::Query(QueryOp::PostProcess {
                    projection,
                    distinct: true,
                    offset: 1,
                    limit: Some(1),
                    computed_columns,
                    ..
                }),
            ) => {
                assert_eq!(projection.as_slice(), ["v".to_string()]);
                assert!(!computed_columns.is_empty());
            }
            other => panic!("{engine:?}: unexpected plan {other:?}"),
        }
    }
}

#[test]
fn lateral_hash_join_with_column_alias_keeps_all_stored_fields() {
    use nodedb_sql::types::{Projection, SqlExpr};

    let mut join = lateral_join(ValidTime::Any);
    if let SqlPlan::Join { right, .. } = &mut join
        && let SqlPlan::Scan { projection, .. } = right.as_mut()
    {
        *projection = vec![Projection::Computed {
            expr: SqlExpr::Column {
                table: None,
                name: "amount".into(),
            },
            alias: "a".into(),
        }];
    }

    // Plain current-state scan stays by-name on the right side.
    let tasks = convert_one(&join, TenantId::new(1), &context()).expect("converts");
    let QueryOp::HashJoin {
        right_collection,
        right_input,
        ..
    } = unwrap_hash_join(&tasks[0].plan)
    else {
        unreachable!()
    };
    assert!(right_input.is_none());
    assert_eq!(right_collection.as_str(), "inner_side");

    // Under a transaction snapshot the embedded scan keeps every field.
    let mut txn_ctx = context();
    txn_ctx.reads_txn_snapshot = true;
    let tasks = convert_one(&join, TenantId::new(1), &txn_ctx).expect("converts");
    let QueryOp::HashJoin { right_input, .. } = unwrap_hash_join(&tasks[0].plan) else {
        unreachable!()
    };
    let embedded = unwrap_broadcast(right_input.as_deref().expect("embedded"));
    match embedded {
        PhysicalPlan::Document(DocumentOp::Scan {
            projection,
            computed_columns,
            ..
        }) => {
            assert!(projection.is_empty());
            assert!(computed_columns.is_empty());
        }
        other => panic!("expected whole-row DocumentOp::Scan, got {other:?}"),
    }
}
