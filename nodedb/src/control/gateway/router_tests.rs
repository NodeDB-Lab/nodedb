use super::*;
use nodedb_physical::physical_plan::{DocumentOp, KvOp, PhysicalPlan};
use nodedb_types::QualifiedCollection;

fn single_node_table() -> RoutingTable {
    RoutingTable::uniform(1, &[1], 1)
}

fn two_node_table() -> RoutingTable {
    // Group 0 → leader=1, Group 1 → leader=2.
    // vShards distributed 50/50 across groups.
    RoutingTable::uniform(2, &[1, 2], 1)
}

#[test]
fn single_node_routes_locally() {
    let table = single_node_table();
    let plan = PhysicalPlan::Kv(KvOp::Get {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "users"),
        key: vec![],
        rls_filters: vec![],
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    let routes = route_plan(
        plan,
        1,
        Some(&table),
        DatabaseId::DEFAULT,
        |_| PartitionStrategy::CollectionHomed,
        &crate::control::gateway::UnwiredKeyExtractor,
    )
    .expect("route");
    assert_eq!(routes.len(), 1);
    assert_eq!(routes[0].decision, RouteDecision::Local);
}

#[test]
fn no_routing_table_routes_locally() {
    let plan = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "x"),
        key: vec![],
        value: vec![],
        ttl_ms: 0,
        surrogate: nodedb_types::Surrogate::new(1),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    let routes = route_plan(
        plan,
        99,
        None,
        DatabaseId::DEFAULT,
        |_| PartitionStrategy::CollectionHomed,
        &crate::control::gateway::UnwiredKeyExtractor,
    )
    .expect("route");
    assert_eq!(routes.len(), 1);
    assert_eq!(routes[0].decision, RouteDecision::Local);
}

#[test]
fn remote_route_when_different_leader() {
    let mut table = two_node_table();
    // Force vShard 0 leader to node 2; we are node 1.
    let group = table.group_for_vshard(0).unwrap();
    table.set_leader(group, 2);

    // Use a collection that hashes to vShard 0.
    // Find one by brute force.
    let collection = find_collection_for_vshard(0);
    let plan = PhysicalPlan::Kv(KvOp::Get {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, &collection),
        key: vec![],
        rls_filters: vec![],
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    let routes = route_plan(
        plan,
        1,
        Some(&table),
        DatabaseId::DEFAULT,
        |_| PartitionStrategy::CollectionHomed,
        &crate::control::gateway::UnwiredKeyExtractor,
    )
    .expect("route");
    assert_eq!(routes.len(), 1);
    match &routes[0].decision {
        RouteDecision::Remote { node_id, .. } => assert_eq!(*node_id, 2),
        other => panic!("expected Remote, got {other:?}"),
    }
}

#[test]
fn single_homed_gather_routes_to_one_vshard() {
    let table = two_node_table();
    let scan = PhysicalPlan::Document(DocumentOp::Scan {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "events"),
        limit: 100,
        offset: 0,
        sort_keys: vec![],
        filters: vec![],
        rls_filters: vec![],
        distinct: false,
        projection: vec![],
        computed_columns: vec![],
        window_functions: vec![],
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        prefilter: None,
    });
    // A single-vShard-homed read reaches the router wrapped in
    // Exchange{Gather} (the shape `convert()` produces). The router must
    // strip the Exchange and route the child to its ONE owning vShard — NOT
    // broadcast to every vShard. Broadcasting a single-homed source
    // returns the full collection from the owning node once per route that
    // lands there (the data-plane scan is not vshard-scoped) → N-fold
    // duplication.
    let plan = PhysicalPlan::Query(nodedb_physical::physical_plan::QueryOp::Exchange(
        nodedb_physical::physical_plan::ExchangeOp {
            child: Box::new(scan),
            mode: nodedb_physical::physical_plan::ExchangeMode::Gather {
                as_aggregate: false,
            },
        },
    ));
    let routes = route_plan(
        plan,
        1,
        Some(&table),
        DatabaseId::DEFAULT,
        |_| PartitionStrategy::CollectionHomed,
        &crate::control::gateway::UnwiredKeyExtractor,
    )
    .expect("route");
    // Exactly ONE route — to the collection's owning vShard.
    assert_eq!(
        routes.len(),
        1,
        "single-homed Exchange{{Gather}} must route to one vShard, not broadcast"
    );
    // The route carries the UNWRAPPED child plan, not the Exchange wrapper
    // (a wrapper shipped to a Data-Plane core is rejected as unresolved).
    assert!(
        matches!(
            routes[0].plan,
            PhysicalPlan::Document(DocumentOp::Scan { .. })
        ),
        "route must carry the unwrapped scan child, got {:?}",
        routes[0].plan
    );
    // It routes to the same single vShard a bare scan of the same collection
    // routes to (the collection's owner).
    assert_eq!(
        routes[0].vshard_id,
        vshard_for_collection(CollectionKey::from_bare(DatabaseId::DEFAULT, "events"))
    );
}

/// Find a collection name that hashes to the given vShard.
fn find_collection_for_vshard(target: u32) -> String {
    for i in 0u64.. {
        let name = format!("col_{i}");
        if vshard_for_collection(CollectionKey::from_bare(DatabaseId::DEFAULT, &name)) == target {
            return name;
        }
    }
    unreachable!()
}

/// Transaction meta-ops carry no collection name, so the router cannot
/// derive their vShard. The vShard 0 fallback stages a write in an overlay
/// the commit never reads, or applies a commit on the wrong core.
#[test]
fn transaction_meta_ops_are_rejected() {
    use nodedb_physical::physical_plan::MetaOp;

    let txn_id = nodedb_types::id::TxnId::new(7);
    for plan in [
        PhysicalPlan::Meta(MetaOp::StageWrite {
            plan: Box::new(PhysicalPlan::Kv(KvOp::Get {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "users"),
                key: vec![],
                rls_filters: vec![],
                surrogate_ceiling: None,
                system_time: nodedb_types::SystemTimeScope::Current,
            })),
            check_facts: Vec::new(),
        }),
        PhysicalPlan::Meta(MetaOp::MarkSavepoint {
            txn_id,
            savepoint: 1,
        }),
        PhysicalPlan::Meta(MetaOp::RollbackToSavepoint {
            txn_id,
            savepoint: 1,
        }),
        PhysicalPlan::Meta(MetaOp::DropTxnOverlay { txn_id }),
        PhysicalPlan::Meta(MetaOp::TransactionBatch {
            plans: vec![],
            txn_id: None,
        }),
        PhysicalPlan::Meta(MetaOp::ResolveTxnPart {
            txn_id: nodedb_types::id::TxnId::new(7),
            plans: vec![],
            part: 0,
            max_part_bytes: 1024,
        }),
        PhysicalPlan::Meta(MetaOp::StageSourcePage {
            txn_id,
            stage_id: 1,
            source_label: "src".into(),
            join_col: "id".into(),
            page_index: 0,
            rows: vec![],
        }),
        PhysicalPlan::Meta(MetaOp::ClassifyStagedWrite {
            txn_id,
            stage_id: 1,
            op: Box::new(DocumentOp::Truncate {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "users"),
                restart_identity: false,
                resolved_sum_targets: vec![],
                declared_primary_key: None,
            }),
            part: 0,
            max_part_bytes: 1024,
            stage_direct: false,
        }),
        PhysicalPlan::Meta(MetaOp::ApplyTransactionRedo {
            redo: vec![],
            collections: vec![],
            sum_targets: vec![],
            origin: nodedb_physical::physical_plan::RedoOrigin::Commit,
            reads: Vec::new(),
            snapshot_ordinal: None,
            calvin: None,
            pins: Default::default(),
        }),
    ] {
        for table in [None, Some(single_node_table())] {
            let result = route_plan(
                plan.clone(),
                1,
                table.as_ref(),
                DatabaseId::DEFAULT,
                |_| PartitionStrategy::CollectionHomed,
                &crate::control::gateway::UnwiredKeyExtractor,
            );
            assert!(is_task_vshard_scoped(&plan), "{plan:?}");
            assert!(
                result.is_err(),
                "transaction meta-op must not be routable via the gateway: {plan:?}"
            );
        }
    }
}

/// The decision pass of the edge `src -> dst`.
fn edge_decision(src: &str) -> PhysicalPlan {
    use nodedb_physical::physical_plan::{EdgePrecondition, GraphOp};
    PhysicalPlan::Graph(GraphOp::ResolveEdgeDelete(Box::new(GraphOp::EdgeDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "g"),
        src_id: src.into(),
        label: "knows".into(),
        dst_id: "dst".into(),
        edge_id: String::new(),
        src_surrogate: nodedb_types::Surrogate::new(1),
        dst_surrogate: nodedb_types::Surrogate::new(2),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        precondition: EdgePrecondition::Unconditional,
    })))
}

#[test]
fn an_edge_decision_goes_to_the_home_of_its_source() {
    let table = two_node_table();
    for src in ["a", "b", "c", "d"] {
        for routing in [None, Some(&table)] {
            let routes = route_plan(
                edge_decision(src),
                1,
                routing,
                DatabaseId::DEFAULT,
                |_| PartitionStrategy::CollectionHomed,
                &crate::control::gateway::UnwiredKeyExtractor,
            )
            .expect("route");
            let homes: Vec<u32> = routes.iter().map(|route| route.vshard_id).collect();
            assert_eq!(homes, [VShardId::from_key(src.as_bytes()).as_u32()]);
        }
    }
    assert!(runs_on_route_vshard(&edge_decision("a")));
}
