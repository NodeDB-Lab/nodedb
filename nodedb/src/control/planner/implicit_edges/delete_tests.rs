use super::*;

#[test]
fn delete_label_default_matches_insert_default() {
    // The delete-side helper substitutes the SAME default label the INSERT
    // side uses when a `ScannedEdge` carries no `_type`, via the shared
    // `resolve_edge_label`. The surrogate-resolution path needs a live
    // `state` and is covered by the cross-node cluster test.
    assert_eq!(resolve_edge_label(None), "edge");
    assert_eq!(resolve_edge_label(Some("ROAD")), "ROAD");
}
