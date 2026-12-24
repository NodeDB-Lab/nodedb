use super::*;

use crate::engine::graph::edge_store::{EdgeRef, EdgeStore};
use crate::types::{DatabaseId, TenantId};
use nodedb_types::Surrogate;

const DB: u64 = 0;
const TID: u64 = 1;

fn coll_key(coll: &str) -> GraphCollKey {
    (DatabaseId::new(DB), TenantId::new(TID), coll.to_string())
}

fn test_edge_store() -> (EdgeStore, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = EdgeStore::open(&dir.path().join("edges")).expect("edge store");
    (store, dir)
}

fn put_state(src: u32, dst: u32) -> EdgeResolveState {
    EdgeResolveState {
        surrogates: Some((src, dst)),
        ..Default::default()
    }
}

fn delete_state(
    src: u32,
    dst: u32,
    check: nodedb_types::RlsWriteCheck,
    staged_override: Option<Option<Vec<u8>>>,
) -> EdgeResolveState {
    EdgeResolveState {
        surrogates: Some((src, dst)),
        staged_properties: Some(None),
        delete_checks: vec![(check, staged_override)],
    }
}

#[test]
fn edge_put_emits_timestamped_tuple_with_surrogates() {
    let (store, _dir) = test_edge_store();
    let crs = nodedb_crs::CrsContext::builtin_only();
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_put(coll_key("g"), "a", "knows", "b", vec![1, 2, 3])
        .unwrap();

    let mut states = BTreeMap::new();
    states.insert(
        edge_identity_key("g", "a", "knows", "b", ""),
        put_state(10, 20),
    );

    let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
    serialize_graph_collection(
        &overlay,
        &coll_key("g"),
        "g",
        &states,
        &store,
        &crs,
        &EdgeOrdinals::fixed(123),
        &mut ops,
    )
    .expect("serialize edge put");
    assert_eq!(ops.len(), 1);
    assert_eq!(ops[0].record_type, RecordType::Put as u32);

    let decoded = zerompk::from_msgpack::<crate::wal::EdgePutRedo>(&ops[0].payload)
        .expect("decode edge put redo");
    assert_eq!(decoded.collection, "g");
    assert_eq!(decoded.src_id, "a");
    assert_eq!(decoded.label, "knows");
    assert_eq!(decoded.dst_id, "b");
    assert_eq!(decoded.properties, vec![1, 2, 3]);
    assert_eq!(decoded.src_surrogate, 10);
    assert_eq!(decoded.dst_surrogate, 20);
    assert_eq!(decoded.system_from, Some(123));
}

#[test]
fn edge_put_without_bound_surrogates_is_typed_error() {
    let (store, _dir) = test_edge_store();
    let crs = nodedb_crs::CrsContext::builtin_only();
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_put(coll_key("g"), "a", "knows", "b", vec![])
        .unwrap();

    let states = BTreeMap::new();
    let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
    let result = serialize_graph_collection(
        &overlay,
        &coll_key("g"),
        "g",
        &states,
        &store,
        &crs,
        &EdgeOrdinals::fixed(123),
        &mut ops,
    );
    assert!(
        result.is_err(),
        "a staged put with no matching plan-carried surrogates must error, not invent one"
    );
}

#[test]
fn edge_delete_emits_timestamped_redo() {
    let (store, _dir) = test_edge_store();
    let crs = nodedb_crs::CrsContext::builtin_only();
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_delete(coll_key("g"), "a", "knows", "b")
        .unwrap();

    let mut states = BTreeMap::new();
    states.insert(
        edge_identity_key("g", "a", "knows", "b", ""),
        delete_state(10, 20, nodedb_types::RlsWriteCheck::NoPolicyApplies, None),
    );
    let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
    serialize_graph_collection(
        &overlay,
        &coll_key("g"),
        "g",
        &states,
        &store,
        &crs,
        &EdgeOrdinals::fixed(123),
        &mut ops,
    )
    .expect("serialize edge delete");
    assert_eq!(ops.len(), 1);
    assert_eq!(ops[0].record_type, RecordType::Delete as u32);

    let decoded = zerompk::from_msgpack::<crate::wal::EdgeDeleteRedo>(&ops[0].payload)
        .expect("decode edge delete redo");
    assert_eq!(decoded.collection, "g");
    assert_eq!(decoded.src_id, "a");
    assert_eq!(decoded.label, "knows");
    assert_eq!(decoded.dst_id, "b");
    assert_eq!(decoded.src_surrogate, 10);
    assert_eq!(decoded.dst_surrogate, 20);
    assert_eq!(
        decoded.system_from,
        Some(123),
        "delete must carry the frozen system-time ordinal for deterministic replay"
    );
}

/// A staged delete whose plan named no pair, or an unbound one, is refused.
#[test]
fn edge_delete_without_bound_surrogates_is_typed_error() {
    let (store, _dir) = test_edge_store();
    let crs = nodedb_crs::CrsContext::builtin_only();
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_delete(coll_key("g"), "a", "knows", "b")
        .unwrap();
    let key = edge_identity_key("g", "a", "knows", "b", "");
    for states in [
        BTreeMap::from([(
            key.clone(),
            delete_state(0, 20, nodedb_types::RlsWriteCheck::NoPolicyApplies, None),
        )]),
        BTreeMap::from([(
            key,
            delete_state(10, 0, nodedb_types::RlsWriteCheck::NoPolicyApplies, None),
        )]),
    ] {
        let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
        let result = serialize_graph_collection(
            &overlay,
            &coll_key("g"),
            "g",
            &states,
            &store,
            &crs,
            &EdgeOrdinals::fixed(123),
            &mut ops,
        );
        assert!(result.is_err(), "an unbound staged delete must be refused");
    }
}

#[test]
fn entries_emit_in_deterministic_edge_identity_order() {
    let (store, _dir) = test_edge_store();
    let crs = nodedb_crs::CrsContext::builtin_only();
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_put(coll_key("g"), "c", "l", "z", vec![])
        .unwrap();
    overlay
        .stage_edge_put(coll_key("g"), "a", "l", "x", vec![])
        .unwrap();
    overlay
        .stage_edge_put(coll_key("g"), "b", "l", "y", vec![])
        .unwrap();

    let mut states = BTreeMap::new();
    for (s, d) in [("a", "x"), ("b", "y"), ("c", "z")] {
        states.insert(edge_identity_key("g", s, "l", d, ""), put_state(1, 2));
    }

    let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
    serialize_graph_collection(
        &overlay,
        &coll_key("g"),
        "g",
        &states,
        &store,
        &crs,
        &EdgeOrdinals::fixed(123),
        &mut ops,
    )
    .expect("serialize");
    let srcs: Vec<String> = ops
        .iter()
        .map(|op| {
            zerompk::from_msgpack::<crate::wal::EdgePutRedo>(&op.payload)
                .expect("decode")
                .src_id
        })
        .collect();
    assert_eq!(srcs, vec!["a", "b", "c"], "src-id ascending order");
}

fn owner_check(owner: &str) -> nodedb_types::RlsWriteCheck {
    let filter = crate::bridge::scan_filter::ScanFilter {
        field: "owner".into(),
        op: crate::bridge::scan_filter::FilterOp::Eq,
        value: nodedb_types::Value::String(owner.into()),
        clauses: Vec::new(),
        expr: None,
    };
    nodedb_types::RlsWriteCheck::from_injected(
        zerompk::to_msgpack_vec(&vec![filter]).expect("encode filter"),
    )
}

fn edge_props(owner: &str) -> Vec<u8> {
    nodedb_types::json_msgpack::json_to_msgpack(&serde_json::json!({ "owner": owner }))
        .expect("encode edge props")
}

#[test]
fn commit_resolve_enforces_edge_delete_rls_and_fails_closed() {
    let (store, _dir) = test_edge_store();
    let crs = nodedb_crs::CrsContext::builtin_only();
    store
        .put_edge_versioned(
            EdgeRef::new(
                DatabaseId::new(DB),
                TenantId::new(TID),
                "g",
                "a",
                "knows",
                "b",
            ),
            &edge_props("bob"),
            1,
            0,
            i64::MAX,
        )
        .expect("seed bob durable edge");

    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_edge_delete(coll_key("g"), "a", "knows", "b")
        .unwrap();

    // Wrong owner in durable edge_store must refuse at commit resolve.
    let mut states = BTreeMap::new();
    let mut colls = BTreeSet::new();
    classify_graph_op(
        &GraphOp::EdgeDelete {
            collection: nodedb_types::QualifiedCollection::new(DatabaseId::new(DB), "g"),
            src_id: "a".into(),
            label: "knows".into(),
            dst_id: "b".into(),
            edge_id: String::new(),
            src_surrogate: Surrogate::new(10),
            dst_surrogate: Surrogate::new(20),
            rls_write_check: owner_check("alice"),
            precondition: nodedb_physical::physical_plan::EdgePrecondition::Unconditional,
        },
        &mut colls,
        &mut states,
    )
    .expect("classify");
    let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
    let denied = serialize_graph_collection(
        &overlay,
        &coll_key("g"),
        "g",
        &states,
        &store,
        &crs,
        &EdgeOrdinals::fixed(123),
        &mut ops,
    );
    assert!(
        matches!(denied, Err(crate::Error::RejectedAuthz { .. })),
        "{denied:?}"
    );
    assert!(ops.is_empty());

    // Tombstone with no recorded delete check must fail closed.
    let no_check_states = BTreeMap::from([(
        edge_identity_key("g", "a", "knows", "b", ""),
        put_state(10, 20),
    )]);
    let missing = serialize_graph_collection(
        &overlay,
        &coll_key("g"),
        "g",
        &no_check_states,
        &store,
        &crs,
        &EdgeOrdinals::fixed(123),
        &mut ops,
    );
    assert!(
        matches!(missing, Err(crate::Error::Internal { .. })),
        "{missing:?}"
    );

    // PendingInjection must fail closed.
    let mut pending_states = BTreeMap::new();
    classify_graph_op(
        &GraphOp::EdgeDelete {
            collection: nodedb_types::QualifiedCollection::new(DatabaseId::new(DB), "g"),
            src_id: "a".into(),
            label: "knows".into(),
            dst_id: "b".into(),
            edge_id: String::new(),
            src_surrogate: Surrogate::new(10),
            dst_surrogate: Surrogate::new(20),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            precondition: nodedb_physical::physical_plan::EdgePrecondition::Unconditional,
        },
        &mut colls,
        &mut pending_states,
    )
    .expect("classify");
    assert!(matches!(
        serialize_graph_collection(
            &overlay,
            &coll_key("g"),
            "g",
            &pending_states,
            &store,
            &crs,
            &EdgeOrdinals::fixed(123),
            &mut ops,
        ),
        Err(crate::Error::Internal { .. })
    ));

    // Put(alice) then Delete(alice) in same txn succeeds using staged properties.
    let mut staged_states = BTreeMap::new();
    let coll = nodedb_types::QualifiedCollection::new(DatabaseId::new(DB), "g");
    classify_graph_op(
        &GraphOp::EdgePut {
            collection: coll.clone(),
            src_id: "a".into(),
            label: "knows".into(),
            dst_id: "b".into(),
            edge_id: String::new(),
            properties: edge_props("alice"),
            src_surrogate: Surrogate::new(10),
            dst_surrogate: Surrogate::new(20),
            valid_from_ms: None,
            valid_until_ms: None,
        },
        &mut colls,
        &mut staged_states,
    )
    .expect("classify put");
    classify_graph_op(
        &GraphOp::EdgeDelete {
            collection: coll,
            src_id: "a".into(),
            label: "knows".into(),
            dst_id: "b".into(),
            edge_id: String::new(),
            src_surrogate: Surrogate::new(10),
            dst_surrogate: Surrogate::new(20),
            rls_write_check: owner_check("alice"),
            precondition: nodedb_physical::physical_plan::EdgePrecondition::Unconditional,
        },
        &mut colls,
        &mut staged_states,
    )
    .expect("classify del");
    ops.clear();
    serialize_graph_collection(
        &overlay,
        &coll_key("g"),
        "g",
        &staged_states,
        &store,
        &crs,
        &EdgeOrdinals::fixed(123),
        &mut ops,
    )
    .expect("staged alice delete must commit");
    assert_eq!(ops.len(), 1);
}

#[test]
fn node_label_set_emits_graph_node_label_set_subrecord() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_node_labels_set(coll_key("g"), "n1", &["Person".to_string()])
        .unwrap();

    let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
    serialize_node_label_deltas(&overlay, &coll_key("g"), |_| Ok(123), &mut ops)
        .expect("serialize");
    assert_eq!(ops.len(), 1);
    assert_eq!(ops[0].record_type, RecordType::GraphNodeLabelSet as u32);

    let decoded = NodeLabelRedo::decode(&ops[0].payload).expect("decode");
    assert_eq!(decoded.node_id, "n1");
    assert_eq!(decoded.labels, vec!["Person".to_string()]);
    assert_eq!(
        decoded.system_from,
        Some(123),
        "the sub-record carries the transaction's ordinal"
    );
}

#[test]
fn node_label_remove_emits_graph_node_label_remove_subrecord() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_node_labels_remove(coll_key("g"), "n1", &["Person".to_string()])
        .unwrap();

    let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
    serialize_node_label_deltas(&overlay, &coll_key("g"), |_| Ok(123), &mut ops)
        .expect("serialize");
    assert_eq!(ops.len(), 1);
    assert_eq!(ops[0].record_type, RecordType::GraphNodeLabelRemove as u32);

    let decoded = NodeLabelRedo::decode(&ops[0].payload).expect("decode");
    assert_eq!(decoded.node_id, "n1");
    assert_eq!(decoded.labels, vec!["Person".to_string()]);
    assert_eq!(decoded.system_from, Some(123));
}

#[test]
fn node_label_added_and_removed_on_same_node_emit_both_subrecords() {
    let mut overlay = GraphTxnOverlay::new();
    overlay
        .stage_node_labels_set(coll_key("g"), "n1", &["Robot".to_string()])
        .unwrap();
    overlay
        .stage_node_labels_remove(coll_key("g"), "n1", &["Person".to_string()])
        .unwrap();

    let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
    serialize_node_label_deltas(&overlay, &coll_key("g"), |_| Ok(123), &mut ops)
        .expect("serialize");
    assert_eq!(
        ops.len(),
        2,
        "a node with both an added and a removed label emits both sub-records"
    );

    let types: Vec<u32> = ops.iter().map(|op| op.record_type).collect();
    assert!(types.contains(&(RecordType::GraphNodeLabelSet as u32)));
    assert!(types.contains(&(RecordType::GraphNodeLabelRemove as u32)));
}

#[test]
fn node_label_deltas_emit_deterministic_bytes_regardless_of_insertion_order() {
    // Two overlays, same final delta, different HashSet insertion order —
    // the encoded redo sub-record bytes must be byte-identical.
    let mut overlay_a = GraphTxnOverlay::new();
    overlay_a
        .stage_node_labels_set(
            coll_key("g"),
            "n1",
            &["Zeta".to_string(), "Alpha".to_string(), "Mu".to_string()],
        )
        .unwrap();

    let mut overlay_b = GraphTxnOverlay::new();
    overlay_b
        .stage_node_labels_set(
            coll_key("g"),
            "n1",
            &["Mu".to_string(), "Zeta".to_string(), "Alpha".to_string()],
        )
        .unwrap();

    let mut ops_a: Vec<crate::wal::RedoSubRecord> = Vec::new();
    serialize_node_label_deltas(&overlay_a, &coll_key("g"), |_| Ok(123), &mut ops_a)
        .expect("serialize a");
    let mut ops_b: Vec<crate::wal::RedoSubRecord> = Vec::new();
    serialize_node_label_deltas(&overlay_b, &coll_key("g"), |_| Ok(123), &mut ops_b)
        .expect("serialize b");

    assert_eq!(ops_a.len(), 1);
    assert_eq!(
        ops_a[0].payload, ops_b[0].payload,
        "sorted labels must produce byte-identical payloads regardless of \
         HashSet insertion order"
    );
}

#[test]
fn no_staged_labels_emits_nothing() {
    let overlay = GraphTxnOverlay::new();
    let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
    serialize_node_label_deltas(&overlay, &coll_key("g"), |_| Ok(123), &mut ops)
        .expect("serialize");
    assert!(ops.is_empty());
}
