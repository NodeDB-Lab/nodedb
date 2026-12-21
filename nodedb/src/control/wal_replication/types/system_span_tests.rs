use super::*;

fn rows(n: usize) -> Vec<u8> {
    let row = nodedb_types::Value::Object(std::collections::HashMap::new());
    nodedb_types::value_to_msgpack(&nodedb_types::Value::Array(vec![row; n])).expect("encode rows")
}

#[test]
fn a_columnar_insert_spans_one_ordinal_per_row() {
    assert_eq!(columnar_rows(&rows(3), 0), 3);
    assert_eq!(columnar_rows(&rows(1), 4), 4, "surrogates count the rows");
}

#[test]
fn a_document_write_spans_one_and_a_barrier_none() {
    let put = ReplicatedWrite::PointPut {
        collection: "c".into(),
        document_id: "d".into(),
        value: Vec::new(),
        surrogate: 1,
        resolved_sum_targets: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
    };
    assert_eq!(put.system_ordinal_span(), Some(1));
    let barrier = ReplicatedWrite::CutBarrier {
        hlc: 1,
        restore_point: 0,
        capture: None,
        mirror: None,
    };
    assert_eq!(barrier.system_ordinal_span(), None);
}

/// A KV write and an array cell write span one ordinal: every replica
/// stamps their versions at the entry's ordinal.
#[test]
fn a_kv_and_an_array_cell_write_span_one() {
    let delete = ReplicatedWrite::KvDelete {
        collection: "c".into(),
        keys: vec![b"k".to_vec()],
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    };
    assert_eq!(delete.system_ordinal_span(), Some(1));
    let cell = ReplicatedWrite::ArrayCellDelete {
        array: "a".into(),
        coords_msgpack: Vec::new(),
        provenance: None,
        incarnation: nodedb_types::Hlc::default(),
    };
    assert_eq!(cell.system_ordinal_span(), Some(1));
}

/// A columnar DELETE spans one ordinal, as an UPDATE does: the
/// tombstones that close its keys take it.
#[test]
fn a_columnar_delete_spans_one() {
    let delete = ReplicatedWrite::ColumnarBulkDml {
        collection: "c".into(),
        filters: Vec::new(),
        is_update: false,
        updates: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
    };
    assert_eq!(delete.system_ordinal_span(), Some(1));
    let resolved = ReplicatedWrite::ColumnarBulkDmlResolved {
        collection: "c".into(),
        is_update: false,
        rows: Vec::new(),
        provenance: None,
        returning: None,
        rls_filters: Vec::new(),
    };
    assert_eq!(resolved.system_ordinal_span(), Some(1));
}

/// A reap's floor is the last ordinal of its expiry millisecond. Any
/// other write carries none.
#[test]
fn a_reap_floors_the_leader_clock_at_its_expiry_instant() {
    let reap = ReplicatedWrite::KvResolvedWrite {
        mutations: vec![super::super::KvResolvedMutationWire::Reap {
            collection: "c".into(),
            key: b"k".to_vec(),
            expire_at_ms: 1_500,
        }],
        response_payload: Vec::new(),
        resolved_now_ms: 2_000,
    };
    assert_eq!(
        reap.ordinal_floor(),
        nodedb_types::ms_to_ordinal_upper(1_500)
    );
    let delete = ReplicatedWrite::KvDelete {
        collection: "c".into(),
        keys: vec![b"k".to_vec()],
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    };
    assert_eq!(delete.ordinal_floor(), 0);
}
