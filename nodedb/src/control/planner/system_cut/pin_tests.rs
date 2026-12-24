use super::*;

const CAP: StatementCap = StatementCap {
    cap: 1_700_000_000_500 * nodedb_types::NANOS_PER_MS + 7,
    marker: 3,
};

#[test]
fn a_past_cut_keeps_its_millisecond_and_takes_the_marker() {
    let mut scope = SystemTimeScope::AsOf(1_700_000_000_000);
    assert!(!pin_site(&mut scope, CAP));
    assert_eq!(
        scope,
        SystemTimeScope::Pinned {
            ordinal: nodedb_types::ms_to_ordinal_upper(1_700_000_000_000),
            cut_marker: 3,
        }
    );
}

#[test]
fn a_future_cut_reads_at_the_cap() {
    let mut scope = SystemTimeScope::AsOf(1_800_000_000_000);
    assert!(pin_site(&mut scope, CAP));
    assert_eq!(
        scope,
        SystemTimeScope::Pinned {
            ordinal: CAP.cap,
            cut_marker: 3,
        }
    );
}

/// An array aggregate's cut pins like any scan's: it takes the cap's
/// ordinal and the marker, so every serving node waits for the cut.
#[test]
fn an_array_aggregate_cut_pins_with_the_marker() {
    use nodedb_physical::physical_plan::{ArrayOp, ArrayReducer, PhysicalPlan};
    let mut plan = PhysicalPlan::Array(ArrayOp::Aggregate {
        array_id: nodedb_array::types::ArrayId::new(nodedb_types::TenantId::new(1), "a"),
        attr_idx: 0,
        reducer: ArrayReducer::Sum,
        group_by_dim: -1,
        cell_filter: None,
        return_partial: false,
        shard_bucket: None,
        system_time: SystemTimeScope::AsOf(1_800_000_000_000),
        valid_at_ms: None,
        region_msgpack: Vec::new(),
        physical: false,
    });
    assert_eq!(latest_unpinned_ms(&plan), Some(1_800_000_000_000));
    let mut capped = false;
    for_each_cut_site(&mut plan, &mut |scope| capped |= pin_site(scope, CAP));
    assert!(capped);
    let PhysicalPlan::Array(ArrayOp::Aggregate { system_time, .. }) = plan else {
        panic!("the plan stays an array aggregate");
    };
    assert_eq!(
        system_time,
        SystemTimeScope::Pinned {
            ordinal: CAP.cap,
            cut_marker: 3,
        }
    );
    assert_eq!(system_time.marked_cut(), Some((CAP.cap, 3)));
}

/// A LATERAL join's inner cut pins with the statement's. It sizes the read
/// cut and takes the marker every serving node waits for.
#[test]
fn a_lateral_inner_cut_pins_with_the_marker() {
    use nodedb_physical::physical_plan::{PhysicalPlan, QueryOp};
    let mut plan = PhysicalPlan::Query(QueryOp::LateralTopK {
        outer_plan: Box::new(PhysicalPlan::Query(QueryOp::FacetCounts {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "outer",
            ),
            filters: Vec::new(),
            rls_filters: Vec::new(),
            fields: Vec::new(),
            limit_per_facet: 0,
            system_time: SystemTimeScope::AsOf(1_700_000_000_000),
        })),
        outer_alias: "o".to_string(),
        inner_collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "inner",
        ),
        inner_filters: Vec::new(),
        inner_rls_filters: Vec::new(),
        inner_order_by: Vec::new(),
        inner_limit: 1,
        inner_computed: Vec::new(),
        correlation_keys: Vec::new(),
        lateral_alias: "l".to_string(),
        projection: Vec::new(),
        join_filters: Vec::new(),
        on_subqueries: Vec::new(),
        left_join: false,
        inner_system_time: SystemTimeScope::AsOf(1_800_000_000_000),
    });
    assert_eq!(latest_unpinned_ms(&plan), Some(1_800_000_000_000));
    for_each_cut_site(&mut plan, &mut |scope| {
        pin_site(scope, CAP);
    });
    for scope in super::super::plan_scopes(&plan) {
        assert!(
            matches!(scope, SystemTimeScope::Pinned { cut_marker: 3, .. }),
            "{scope:?}"
        );
    }
}

#[test]
fn a_live_pinned_or_audit_scope_stays() {
    for scope in [
        SystemTimeScope::Current,
        SystemTimeScope::AllVersions,
        SystemTimeScope::Pinned {
            ordinal: 9,
            cut_marker: 0,
        },
    ] {
        let mut site = scope;
        assert!(!pin_site(&mut site, CAP));
        assert_eq!(site, scope);
    }
}

/// Inside a block, a live read reads the snapshot with its staged writes,
/// and an `AS OF SYSTEM TIME` reads its own cut under the snapshot.
#[test]
fn a_block_read_pins_to_the_snapshot() {
    let mut live = SystemTimeScope::Current;
    pin_snapshot_site(&mut live, CAP);
    assert_eq!(
        live,
        SystemTimeScope::TxnSnapshot {
            ordinal: CAP.cap,
            cut_marker: 3,
        }
    );
    assert_eq!(live.marked_cut(), Some((CAP.cap, 3)));

    let mut past = SystemTimeScope::AsOf(1_700_000_000_000);
    pin_snapshot_site(&mut past, CAP);
    assert_eq!(
        past,
        SystemTimeScope::Pinned {
            ordinal: nodedb_types::ms_to_ordinal_upper(1_700_000_000_000),
            cut_marker: 3,
        }
    );

    let mut future = SystemTimeScope::AsOf(1_800_000_000_000);
    pin_snapshot_site(&mut future, CAP);
    assert_eq!(
        future,
        SystemTimeScope::Pinned {
            ordinal: CAP.cap,
            cut_marker: 3,
        },
        "a time past the snapshot reads at the snapshot"
    );

    let mut audit = SystemTimeScope::AllVersions;
    pin_snapshot_site(&mut audit, CAP);
    assert_eq!(audit, SystemTimeScope::AllVersions);
}

/// A graph walk of a block reads the snapshot. A walk at a cut past the
/// snapshot reads at the snapshot. An earlier cut stays.
#[test]
fn a_block_graph_walk_pins_to_the_snapshot() {
    let mut live = GraphReadScope::default();
    pin_graph_scope(&mut live, CAP);
    assert_eq!(live.system, GraphSystemCut::TxnSnapshot(CAP.cap));
    assert_eq!(live.cut_marker, 3);

    let mut past = GraphReadScope::at_installed_cut(5, None);
    pin_graph_scope(&mut past, CAP);
    assert_eq!(past, GraphReadScope::at_installed_cut(5, None));

    let mut future = GraphReadScope::at_installed_cut(CAP.cap + 1, None);
    pin_graph_scope(&mut future, CAP);
    assert_eq!(future.system, GraphSystemCut::AtOrdinal(CAP.cap));
    assert_eq!(future.cut_marker, 3);
}

/// Every read of a block's planned statement, a KV get and an aggregate
/// among them, carries the snapshot.
#[test]
fn every_read_of_a_block_statement_carries_the_snapshot() {
    use nodedb_physical::physical_plan::{KvOp, PhysicalPlan, QueryOp};
    let collection = nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, "c");
    let task = |plan| PhysicalTask {
        tenant_id: nodedb_types::TenantId::new(1),
        database_id: nodedb_types::DatabaseId::DEFAULT,
        vshard_id: nodedb_types::id::VShardId::new(0),
        plan,
        post_set_op: nodedb_physical::physical_task::PostSetOp::None,
        txn_id: None,
    };
    let mut tasks = vec![
        task(PhysicalPlan::Kv(KvOp::Get {
            collection: collection.clone(),
            key: b"k".to_vec(),
            rls_filters: Vec::new(),
            surrogate_ceiling: None,
            system_time: SystemTimeScope::Current,
        })),
        task(PhysicalPlan::Query(QueryOp::Aggregate {
            collection,
            input: None,
            group_by: Vec::new(),
            aggregates: Vec::new(),
            filters: Vec::new(),
            rls_filters: Vec::new(),
            system_time: SystemTimeScope::Current,
            having: Vec::new(),
            limit: usize::MAX,
            sub_group_by: Vec::new(),
            sub_aggregates: Vec::new(),
            grouping_sets: Vec::new(),
            sort_keys: Vec::new(),
            group_key_aliases: Vec::new(),
        })),
    ];
    pin_txn_snapshot(&mut tasks, CAP);
    let snapshot = SystemTimeScope::TxnSnapshot {
        ordinal: CAP.cap,
        cut_marker: 3,
    };
    for task in &tasks {
        assert_eq!(super::super::plan_scopes(&task.plan), vec![snapshot]);
    }
}

/// Inside a block a predicate write matches at the snapshot, and every
/// read that scans a collection by name reads at it: a facet count, a
/// recursive scan, a LATERAL join's inner side, and a by-name join.
#[test]
fn a_block_predicate_write_and_by_name_read_take_the_snapshot() {
    use nodedb_physical::physical_plan::{ColumnarOp, DocumentOp, KvOp, PhysicalPlan, QueryOp};
    let collection =
        || nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, "c");
    let current = SystemTimeScope::Current;
    let mut plans = vec![
        PhysicalPlan::Document(DocumentOp::BulkDelete {
            collection: collection(),
            filters: Vec::new(),
            returning: None,
            ollp_predicted_surrogates: None,
            ollp_predicted_edges: None,
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
            system_time: current,
            limit: None,
        }),
        PhysicalPlan::Kv(KvOp::PredicateUpdate {
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            collection: collection(),
            filters: Vec::new(),
            updates: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: Vec::new(),
            system_time: current,
        }),
        PhysicalPlan::Columnar(ColumnarOp::Delete {
            collection: collection(),
            filters: Vec::new(),
            system_from: None,
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            system_time: current,
            returning: None,
            rls_filters: Vec::new(),
            limit: None,
        }),
        PhysicalPlan::Query(QueryOp::FacetCounts {
            collection: collection(),
            filters: Vec::new(),
            rls_filters: Vec::new(),
            fields: Vec::new(),
            limit_per_facet: 0,
            system_time: current,
        }),
        PhysicalPlan::Query(QueryOp::RecursiveScan {
            collection: collection(),
            rls_filters: Vec::new(),
            base_filters: Vec::new(),
            recursive_filters: Vec::new(),
            join_link: None,
            max_iterations: 1,
            distinct: false,
            limit: 1,
            step: nodedb_physical::physical_plan::RecursiveStep::default(),
            input: None,
            system_time: current,
        }),
        PhysicalPlan::Query(QueryOp::NestedLoopJoin {
            left_collection: collection(),
            right_collection: collection(),
            condition: Vec::new(),
            join_type: "inner".into(),
            limit: 1,
            left_rls_filters: Vec::new(),
            right_rls_filters: Vec::new(),
            left_input: None,
            right_input: None,
            system_time: current,
        }),
    ];
    let snapshot = SystemTimeScope::TxnSnapshot {
        ordinal: CAP.cap,
        cut_marker: 3,
    };
    for plan in &mut plans {
        pin_plan_txn_snapshot(plan, CAP);
        assert_eq!(super::super::plan_scopes(plan), vec![snapshot], "{plan:?}");
    }
}
