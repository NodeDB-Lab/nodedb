use super::*;

#[derive(zerompk::ToMessagePack)]
#[msgpack(map)]
struct SummaryWithoutOwnership {
    edge_count: u64,
    distinct_node_count: u64,
    distinct_label_count: u64,
}

#[test]
fn summary_decode_refuses_missing_ownership_version() {
    let bytes = zerompk::to_msgpack_vec(&SummaryWithoutOwnership {
        edge_count: 2,
        distinct_node_count: 4,
        distinct_label_count: 1,
    })
    .expect("encode summary without ownership");
    assert!(SummaryRow::decode(&bytes).is_err());
}

#[test]
fn ownership_aware_summary_round_trips_version() {
    let summary = SummaryRow::zero();
    let bytes = summary.encode().expect("encode current summary");
    assert_eq!(SummaryRow::decode(&bytes).unwrap(), summary);
}
