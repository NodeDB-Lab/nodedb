use super::*;

fn version(system_from: i64, properties: Option<Vec<u8>>) -> RestoredEdgeVersion {
    RestoredEdgeVersion {
        collection: "g".into(),
        src_id: "a".into(),
        label: "L".into(),
        dst_id: "b".into(),
        edge_id: String::new(),
        src_surrogate: 1,
        dst_surrogate: 2,
        system_from,
        valid_time: properties.as_ref().map(|_| (0, i64::MAX)),
        properties,
    }
}

/// A restored version keeps its system time and carries the
/// transaction's ordinal as its applied ordinal. A tombstone does too.
#[test]
fn a_restored_version_is_applied_at_the_transactions_ordinal() {
    let put = restored_edge(&version(100, Some(b"p".to_vec())), 5_000).expect("put");
    assert_eq!(put.record_type, RecordType::Put as u32);
    let put: EdgePutRedo = zerompk::from_msgpack(&put.payload).expect("decode put");
    assert_eq!((put.system_from, put.applied), (Some(100), Some(5_000)));

    let tombstone = restored_edge(&version(200, None), 5_000).expect("tombstone");
    assert_eq!(tombstone.record_type, RecordType::Delete as u32);
    let tombstone: EdgeDeleteRedo =
        zerompk::from_msgpack(&tombstone.payload).expect("decode tombstone");
    assert_eq!(
        (tombstone.system_from, tombstone.applied),
        (Some(200), Some(5_000))
    );
}

/// A version above the transaction's ordinal keeps its system time and
/// is applied at the ordinal.
#[test]
fn a_version_above_the_ordinal_is_applied_at_the_ordinal() {
    let put = restored_edge(&version(9_000, Some(Vec::new())), 5_000).expect("put");
    let put: EdgePutRedo = zerompk::from_msgpack(&put.payload).expect("decode put");
    assert_eq!((put.system_from, put.applied), (Some(9_000), Some(5_000)));
}

fn labels(names: &[&str]) -> Vec<String> {
    names.iter().map(|n| n.to_string()).collect()
}

fn decode(ops: &[RedoSubRecord]) -> Vec<(i64, Vec<String>)> {
    ops.iter()
        .map(|op| {
            assert_eq!(op.record_type, RecordType::GraphNodeLabelSet as u32);
            let op = NodeLabelRedo::decode(&op.payload).expect("decode label op");
            assert!(op.exact, "a restored label set is exact");
            (op.system_from.expect("a carried ordinal"), op.labels)
        })
        .collect()
}

/// Each version keeps its system time. A history that ends at the
/// current set adds nothing.
#[test]
fn restored_label_versions_keep_their_system_time() {
    let node = RestoredNodeLabels {
        node_id: "alice".into(),
        versions: vec![(100, labels(&["Person"])), (200, labels(&["Admin"]))],
        current: labels(&["Admin"]),
    };
    let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
    restored_labels(&node, 5_000, &mut ops).expect("resolve");
    assert_eq!(
        decode(&ops),
        vec![(100, labels(&["Person"])), (200, labels(&["Admin"]))]
    );
}

/// A current set the history does not end at lands above the newest
/// version and the transaction's ordinal.
#[test]
fn a_current_set_past_the_history_lands_above_it() {
    let node = RestoredNodeLabels {
        node_id: "alice".into(),
        versions: vec![(9_000, labels(&["Person"]))],
        current: labels(&["Robot"]),
    };
    let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
    restored_labels(&node, 5_000, &mut ops).expect("resolve");
    assert_eq!(
        decode(&ops),
        vec![(9_000, labels(&["Person"])), (9_001, labels(&["Robot"]))]
    );
    let unversioned = RestoredNodeLabels {
        node_id: "bob".into(),
        versions: Vec::new(),
        current: labels(&["City"]),
    };
    let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
    restored_labels(&unversioned, 5_000, &mut ops).expect("resolve");
    assert_eq!(decode(&ops), vec![(5_000, labels(&["City"]))]);
}
