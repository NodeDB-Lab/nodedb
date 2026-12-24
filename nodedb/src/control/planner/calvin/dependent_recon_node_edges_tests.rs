use super::*;

fn triple(src: &str, dst: &str) -> EdgeTuple {
    (
        src.to_string(),
        "KNOWS".to_string(),
        dst.to_string(),
        String::new(),
    )
}

/// A node on another key vShard than `node`.
fn node_homed_apart_from(node: &str) -> String {
    let home = VShardId::from_key(node.as_bytes());
    (0..)
        .map(|i| format!("peer{i}"))
        .find(|peer| VShardId::from_key(peer.as_bytes()) != home)
        .unwrap_or_default()
}

/// A node delete whose incident edge's other endpoint homes on another
/// vShard guards the node on its key home and deletes the edge from the
/// owner, and the transaction takes both homes of the edge as
/// participants. Both homes then apply one `EdgeDelete` under the one
/// ordinal the transaction decides.
#[test]
fn a_cross_shard_incident_edge_is_deleted_on_both_homes() {
    let peer = node_homed_apart_from("alice");
    let nodes = vec![NodeIncidentEdges {
        node: "alice".to_string(),
        edges: vec![triple("alice", &peer)],
    }];
    let bound: HashMap<&str, Surrogate> = HashMap::from([
        ("alice", Surrogate::new(1)),
        (peer.as_str(), Surrogate::new(2)),
    ]);
    let (guards, deletes) = build_node_delete_tasks(
        TenantId::new(1),
        DatabaseId::DEFAULT,
        NodeDeletePlan {
            collection: "users",
            guarded: &nodes,
            deleted: &nodes,
            already_deleted: &BTreeSet::new(),
        },
        &bound,
    )
    .expect("tasks");

    assert_eq!(guards.len(), 1);
    assert_eq!(guards[0].vshard_id, VShardId::from_key(b"alice"));
    let PhysicalPlan::Graph(GraphOp::NodeEdgeGuard { expected, .. }) = &guards[0].plan else {
        panic!("expected a node guard, got {:?}", guards[0].plan);
    };
    assert_eq!(expected.len(), 1);
    assert_eq!(
        (expected[0].src_surrogate, expected[0].dst_surrogate),
        (Surrogate::new(1), Surrogate::new(2))
    );

    assert_eq!(deletes.len(), 1);
    let homes = RecordHomes::edge("alice", &peer);
    assert_eq!(deletes[0].vshard_id, homes.owner());

    let mut tasks = guards;
    tasks.extend(deletes);
    let tx = super::super::build_single_vshard_tx_class(&tasks, TenantId::new(1), &[])
        .expect("tx class");
    let participants: Vec<u32> = tx
        .participating_vshards()
        .iter()
        .map(|v| v.as_u32())
        .collect();
    for home in [homes.owner(), homes.second()] {
        assert!(
            participants.contains(&home.as_u32()),
            "home {home:?} participates: {participants:?}"
        );
    }
}

/// An edge between two deleted nodes, or one another task already
/// deletes, is deleted once. Each node still guards all its edges.
#[test]
fn a_shared_or_covered_edge_is_deleted_once() {
    let nodes = vec![
        NodeIncidentEdges {
            node: "a".to_string(),
            edges: vec![triple("a", "b"), triple("a", "c")],
        },
        NodeIncidentEdges {
            node: "b".to_string(),
            edges: vec![triple("a", "b")],
        },
    ];
    let bound: HashMap<&str, Surrogate> = HashMap::from([
        ("a", Surrogate::new(1)),
        ("b", Surrogate::new(2)),
        ("c", Surrogate::new(3)),
    ]);
    let covered = BTreeSet::from([triple("a", "c")]);
    let (guards, deletes) = build_node_delete_tasks(
        TenantId::new(1),
        DatabaseId::DEFAULT,
        NodeDeletePlan {
            collection: "users",
            guarded: &nodes,
            deleted: &nodes,
            already_deleted: &covered,
        },
        &bound,
    )
    .expect("tasks");
    assert_eq!(guards.len(), 2);
    assert_eq!(
        planned_edge_deletes(&deletes),
        BTreeSet::from([triple("a", "b")])
    );
    assert_eq!(deletes.len(), 1);
}

/// An endpoint the resolver did not bind is an error, never a zero
/// surrogate.
#[test]
fn an_unbound_endpoint_is_an_error() {
    let nodes = vec![NodeIncidentEdges {
        node: "a".to_string(),
        edges: vec![triple("a", "b")],
    }];
    let bound: HashMap<&str, Surrogate> = HashMap::from([("a", Surrogate::new(1))]);
    assert!(
        build_node_delete_tasks(
            TenantId::new(1),
            DatabaseId::DEFAULT,
            NodeDeletePlan {
                collection: "users",
                guarded: &nodes,
                deleted: &nodes,
                already_deleted: &BTreeSet::new(),
            },
            &bound,
        )
        .is_err()
    );
}

fn entry(label: &str, node: &str) -> Value {
    Value::Object(HashMap::from([
        ("label".to_string(), Value::String(label.to_string())),
        ("node".to_string(), Value::String(node.to_string())),
    ]))
}

#[test]
fn a_neighbors_payload_decodes_to_label_node_pairs() {
    let payload = nodedb_types::value_to_msgpack(&Value::Array(vec![
        entry("KNOWS", "bob"),
        entry("LIKES", "carol"),
    ]))
    .expect("encode");
    assert_eq!(
        decode_neighbors(&payload).expect("decode"),
        vec![
            ("KNOWS".to_string(), "bob".to_string(), String::new()),
            ("LIKES".to_string(), "carol".to_string(), String::new()),
        ]
    );
    assert!(decode_neighbors(&[]).expect("empty").is_empty());
}

#[test]
fn a_neighbors_payload_that_is_not_an_array_is_an_error() {
    let payload = nodedb_types::value_to_msgpack(&entry("KNOWS", "bob")).expect("encode");
    assert!(decode_neighbors(&payload).is_err());
}

#[test]
fn planned_edge_deletes_names_only_edge_deletes() {
    let task = |plan| PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        plan,
        post_set_op: PostSetOp::None,
        txn_id: None,
    };
    let tasks = vec![
        task(PhysicalPlan::Graph(GraphOp::EdgeDelete {
            collection: QualifiedCollection::from_stored(DatabaseId::DEFAULT, "c".to_string())
                .expect("bare name"),
            src_id: "a".to_string(),
            label: "L".to_string(),
            dst_id: "b".to_string(),
            edge_id: String::new(),
            src_surrogate: nodedb_types::Surrogate::new(1),
            dst_surrogate: nodedb_types::Surrogate::new(2),
            rls_write_check: nodedb_types::RlsWriteCheck::decided_earlier_in_request(),
            precondition: nodedb_physical::physical_plan::EdgePrecondition::Unconditional,
        })),
        task(PhysicalPlan::Graph(GraphOp::NodeEdgeGuard {
            collection: QualifiedCollection::from_stored(DatabaseId::DEFAULT, "c".to_string())
                .expect("bare name"),
            node_id: "a".to_string(),
            expected: Vec::new(),
        })),
    ];
    assert_eq!(
        planned_edge_deletes(&tasks),
        BTreeSet::from([(
            "a".to_string(),
            "L".to_string(),
            "b".to_string(),
            String::new()
        )])
    );
}
