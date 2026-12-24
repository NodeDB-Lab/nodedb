use super::*;
use nodedb_array::types::ArrayId;
use nodedb_physical::physical_plan::{ClusterArrayOp, CrdtOp, GraphOp};
use nodedb_types::{PayloadIndexKind, Surrogate, TenantId, VectorQuantization, VectorStorageDtype};

fn vshards_of(plan: &PhysicalPlan) -> Vec<u32> {
    match plan_vshard(plan) {
        PlanRouting::Vshards(v) => v.iter().map(|x| x.as_u32()).collect(),
        PlanRouting::ControlPlaneOnly | PlanRouting::NotAWrite | PlanRouting::Unroutable(_) => {
            panic!("expected Vshards routing")
        }
    }
}

/// Find two distinct string keys whose `from_key` vShards differ.
fn two_distinct_key_vshards() -> (String, String, u32, u32) {
    let mut first: Option<(String, u32)> = None;
    for i in 0u32..2048 {
        let key = format!("node_{i}");
        let v = VShardId::from_key(key.as_bytes()).as_u32();
        if let Some((ref fkey, fv)) = first {
            if fv != v {
                return (fkey.clone(), key, fv, v);
            }
        } else {
            first = Some((key, v));
        }
    }
    panic!("could not find two distinct-vshard keys in 2048 tries");
}

#[test]
fn plan_vshard_routes_edge_to_both_endpoints() {
    let (src_id, dst_id, src_v, dst_v) = two_distinct_key_vshards();
    assert_ne!(src_v, dst_v);

    let plan = PhysicalPlan::Graph(GraphOp::EdgePut {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "follows"),
        src_id: src_id.clone(),
        label: "knows".to_owned(),
        dst_id: dst_id.clone(),
        edge_id: String::new(),
        properties: Vec::new(),
        src_surrogate: Surrogate::new(1),
        dst_surrogate: Surrogate::new(2),
        valid_from_ms: None,
        valid_until_ms: None,
    });

    let mut got = vshards_of(&plan);
    got.sort_unstable();
    let mut want = vec![src_v, dst_v];
    want.sort_unstable();
    assert_eq!(got, want, "edge plan routes to both from_key endpoints");
}

#[test]
fn plan_vshard_routes_edge_batch_to_union_of_endpoints() {
    let (src_id, dst_id, src_v, dst_v) = two_distinct_key_vshards();
    assert_ne!(src_v, dst_v);

    let edge = |src: &str, dst: &str| nodedb_physical::physical_plan::BatchEdge {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "follows"),
        src_id: src.to_owned(),
        label: "knows".to_owned(),
        dst_id: dst.to_owned(),
        edge_id: String::new(),
        src_surrogate: Surrogate::new(1),
        dst_surrogate: Surrogate::new(2),
        valid_from_ms: None,
        valid_until_ms: None,
        properties: Vec::new(),
        precondition: nodedb_physical::physical_plan::EdgePrecondition::Unconditional,
    };

    // Two edges over the same endpoint pair: the union must dedupe.
    let plan = PhysicalPlan::Graph(GraphOp::EdgePutBatch {
        edges: vec![edge(&src_id, &dst_id), edge(&src_id, &dst_id)],
    });

    let mut got = vshards_of(&plan);
    got.sort_unstable();
    let mut want = vec![src_v, dst_v];
    want.sort_unstable();
    assert_eq!(got, want, "edge batch routes to the union of its endpoints");
}

#[test]
fn plan_vshard_routes_node_labels_by_node_key() {
    let (node_id, _, node_v, _) = two_distinct_key_vshards();

    for plan in [
        PhysicalPlan::Graph(GraphOp::SetNodeLabels {
            node_id: node_id.clone(),
            labels: vec!["Person".to_owned()],
        }),
        PhysicalPlan::Graph(GraphOp::RemoveNodeLabels {
            node_id: node_id.clone(),
            labels: vec!["Person".to_owned()],
        }),
    ] {
        assert_eq!(
            vshards_of(&plan),
            vec![node_v],
            "node-label write is key-homed on node_id"
        );
    }
}

#[test]
fn plan_vshard_single_when_endpoints_collide() {
    // src == dst → a single deduped vShard.
    let key = "self".to_owned();
    let v = VShardId::from_key(key.as_bytes()).as_u32();
    let plan = PhysicalPlan::Graph(GraphOp::EdgePut {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "follows"),
        src_id: key.clone(),
        label: "knows".to_owned(),
        dst_id: key,
        edge_id: String::new(),
        properties: Vec::new(),
        src_surrogate: Surrogate::new(1),
        dst_surrogate: Surrogate::new(1),
        valid_from_ms: None,
        valid_until_ms: None,
    });
    assert_eq!(vshards_of(&plan), vec![v]);
}

#[test]
fn plan_vshard_routes_crdt_list_ops_to_collection_vshard() {
    let list_ops = [
        (
            "ListInsert",
            PhysicalPlan::Crdt(CrdtOp::ListInsert {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
                document_id: "id1".to_owned(),
                list_path: "blocks".to_owned(),
                index: 0,
                fields: Vec::new(),
                surrogate: Surrogate::new(1),
            }),
        ),
        (
            "ListDelete",
            PhysicalPlan::Crdt(CrdtOp::ListDelete {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
                document_id: "id1".to_owned(),
                list_path: "blocks".to_owned(),
                index: 0,
                surrogate: Surrogate::new(1),
            }),
        ),
        (
            "ListMove",
            PhysicalPlan::Crdt(CrdtOp::ListMove {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
                document_id: "id1".to_owned(),
                list_path: "blocks".to_owned(),
                from_index: 0,
                to_index: 1,
                surrogate: Surrogate::new(1),
            }),
        ),
    ];

    for (name, plan) in &list_ops {
        assert!(
            matches!(plan_vshard(plan), PlanRouting::Vshards(_)),
            "{name} must be routable"
        );
    }
}

#[test]
fn document_truncate_routes_to_collection_vshard() {
    let plan = PhysicalPlan::Document(DocumentOp::Truncate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        restart_identity: false,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
    });
    let want = collection_vshard("docs").as_u32();
    assert_eq!(vshards_of(&plan), vec![want]);
}

#[test]
fn collection_routing_preserves_database_scope() {
    let db = DatabaseId::new(7);
    let collection = (0..2048)
        .map(|i| format!("db_scoped_{i}"))
        .find(|name| {
            CollectionKey::from_bare(DatabaseId::DEFAULT, name).vshard()
                != CollectionKey::from_bare(db, name).vshard()
        })
        .expect("collection whose home differs by database");
    let plan = PhysicalPlan::Document(DocumentOp::Truncate {
        collection: QualifiedCollection::new(db, &collection),
        restart_identity: false,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
    });
    // The plan carries the qualified name; the home is the bare key's.
    let expected = CollectionKey::from_bare(db, &collection).vshard();
    match plan_vshard_in_database(&plan, db) {
        PlanRouting::Vshards(actual) => assert_eq!(actual, vec![expected]),
        PlanRouting::ControlPlaneOnly | PlanRouting::NotAWrite | PlanRouting::Unroutable(_) => {
            panic!("document truncate must be database-scoped")
        }
    }
}

#[test]
fn columnar_update_and_delete_route_to_collection_vshard() {
    let want = collection_vshard("metrics").as_u32();

    let update = PhysicalPlan::Columnar(ColumnarOp::Update {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "metrics"),
        filters: Vec::new(),
        updates: Vec::new(),
        system_from: None,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        system_time: nodedb_types::SystemTimeScope::Current,
        returning: None,
        rls_filters: Vec::new(),
        assigns_key: false,
    });
    assert_eq!(vshards_of(&update), vec![want]);

    let delete = PhysicalPlan::Columnar(ColumnarOp::Delete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "metrics"),
        filters: Vec::new(),
        system_from: None,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        system_time: nodedb_types::SystemTimeScope::Current,
        returning: None,
        rls_filters: Vec::new(),
        limit: None,
    });
    assert_eq!(vshards_of(&delete), vec![want]);
}

#[test]
fn vector_direct_upsert_and_multi_vector_delete_route_to_collection_vshard() {
    let want = collection_vshard("vecs").as_u32();

    let direct_upsert = PhysicalPlan::Vector(VectorOp::DirectUpsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "vecs"),
        field: "emb".to_owned(),
        surrogate: Surrogate::new(3),
        pk_bytes: Vec::new(),
        vector: vec![0.5, 0.6],
        payload: vec![1, 2, 3],
        quantization: VectorQuantization::None,
        storage_dtype: VectorStorageDtype::F32,
        payload_indexes: vec![("tenant_id".to_owned(), PayloadIndexKind::Equality)],
        returning: None,
        rls_filters: Vec::new(),
        on_conflict_updates: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::decided_earlier_in_request(),
    });
    assert_eq!(vshards_of(&direct_upsert), vec![want]);

    let multi_vector_delete = PhysicalPlan::Vector(VectorOp::MultiVectorDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "vecs"),
        field_name: "colbert".to_owned(),
        document_surrogate: Surrogate::new(2),
    });
    assert_eq!(vshards_of(&multi_vector_delete), vec![want]);
}

#[test]
fn crdt_set_drop_constraints_and_restore_route_to_collection_vshard() {
    let want = collection_vshard("docs").as_u32();

    let set_constraints = PhysicalPlan::Crdt(CrdtOp::SetConstraints {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        constraint_version: 1,
        constraints: Vec::new(),
    });
    assert_eq!(vshards_of(&set_constraints), vec![want]);

    let drop_constraints = PhysicalPlan::Crdt(CrdtOp::DropConstraints {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        constraint_version: 1,
    });
    assert_eq!(vshards_of(&drop_constraints), vec![want]);

    let restore = PhysicalPlan::Crdt(CrdtOp::RestoreToVersion {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        document_id: "id1".to_owned(),
        target_version_json: "{}".to_owned(),
        surrogate: Surrogate::new(1),
    });
    assert_eq!(vshards_of(&restore), vec![want]);
}

#[test]
fn cluster_array_routes_control_plane_only() {
    let plan = PhysicalPlan::ClusterArray(ClusterArrayOp::Put {
        array_id: ArrayId::new(TenantId::new(1), "genome"),
        array_id_msgpack: Vec::new(),
        cells: Vec::new(),
        wal_lsn: 0,
        prefix_bits: 8,
    });
    assert!(matches!(plan_vshard(&plan), PlanRouting::ControlPlaneOnly));
}

#[test]
fn document_merge_is_unroutable() {
    let plan = PhysicalPlan::Document(DocumentOp::Merge {
        target_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        source: nodedb_physical::physical_plan::RowSource::whole_collection(
            QualifiedCollection::new(DatabaseId::DEFAULT, "staging"),
        ),
        source_alias: "s".to_owned(),
        target_join_col: "id".to_owned(),
        source_join_col: "id".to_owned(),
        clauses: Vec::new(),
        returning: None,
        resolved_inserts: None,
        resolved_insert_identities: Vec::new(),
        source_rows: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        target_system_time: nodedb_types::SystemTimeScope::Current,
    });
    assert!(matches!(plan_vshard(&plan), PlanRouting::Unroutable(_)));
}

#[test]
fn array_cell_writes_route_to_their_tile_vshard() {
    let put = PhysicalPlan::Array(ArrayOp::Put {
        array_id: ArrayId::new(TenantId::new(1), "genome"),
        cells_msgpack: Vec::new(),
        wal_lsn: 0,
        provenance: None,
        vshard_id: 77,
    });
    assert_eq!(vshards_of(&put), vec![77]);
    let delete = PhysicalPlan::Array(ArrayOp::Delete {
        array_id: ArrayId::new(TenantId::new(1), "genome"),
        coords_msgpack: Vec::new(),
        wal_lsn: 0,
        provenance: None,
        vshard_id: 12,
    });
    assert_eq!(vshards_of(&delete), vec![12]);
    let flush = PhysicalPlan::Array(ArrayOp::Flush {
        array_id: ArrayId::new(TenantId::new(1), "genome"),
        wal_lsn: 0,
    });
    assert!(matches!(plan_vshard(&flush), PlanRouting::Unroutable(_)));
}

#[test]
fn document_update_from_join_is_unroutable() {
    let plan = PhysicalPlan::Document(DocumentOp::UpdateFromJoin {
        target_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        source: nodedb_physical::physical_plan::RowSource::whole_collection(
            QualifiedCollection::new(DatabaseId::DEFAULT, "staging"),
        ),
        source_alias: "s".to_owned(),
        target_join_col: "id".to_owned(),
        source_join_col: "id".to_owned(),
        updates: Vec::new(),
        target_filters: Vec::new(),
        returning: None,
        source_rows: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        target_system_time: nodedb_types::SystemTimeScope::Current,
    });
    assert!(matches!(plan_vshard(&plan), PlanRouting::Unroutable(_)));
}

#[test]
fn kv_transfer_item_is_unroutable() {
    let plan = PhysicalPlan::Kv(KvOp::TransferItem {
        source_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "inbox"),
        dest_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "archive"),
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        item_key: vec![1, 2, 3],
        dest_key: vec![4, 5, 6],
        surrogate: Surrogate::new(1),
        source_rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        dest_rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });
    assert!(matches!(plan_vshard(&plan), PlanRouting::Unroutable(_)));
}

#[test]
fn empty_edge_batch_is_unroutable_not_silently_empty() {
    let plan = PhysicalPlan::Graph(GraphOp::EdgePutBatch { edges: Vec::new() });
    assert!(
        matches!(plan_vshard(&plan), PlanRouting::Unroutable(_)),
        "an empty edge batch must be a named Unroutable, never a silent empty vshard list"
    );
}
