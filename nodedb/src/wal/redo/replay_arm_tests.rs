use super::RedoArm;

/// Whether replay dispatches `arm` through [`RedoArm::DISPATCH`]. The
/// match is exhaustive, so a new variant fails to compile here until
/// its place is decided.
fn dispatched(arm: RedoArm) -> bool {
    match arm {
        RedoArm::Reconstitute => false,
        RedoArm::Vector
        | RedoArm::VectorExtended
        | RedoArm::Document
        | RedoArm::Kv
        | RedoArm::Timeseries
        | RedoArm::Array
        | RedoArm::Crdt
        | RedoArm::Fts
        | RedoArm::Spatial
        | RedoArm::GraphNodeLabel
        | RedoArm::Graph
        | RedoArm::GraphNodeLabelRedo => true,
    }
}

/// Errors rank by the variant order, so the dispatch order must be the
/// variant order: strictly ascending, every dispatched arm once, and
/// every arm after `Reconstitute`.
#[test]
fn dispatch_order_matches_replay_order() {
    for pair in RedoArm::DISPATCH.windows(2) {
        assert!(pair[0] < pair[1], "{:?} runs before {:?}", pair[0], pair[1]);
    }
    for arm in RedoArm::DISPATCH {
        assert!(dispatched(arm), "{arm:?} is no dispatched arm");
        assert!(
            RedoArm::Reconstitute < arm,
            "{arm:?} ranks before reconstitution"
        );
    }
    let all = [
        RedoArm::Reconstitute,
        RedoArm::Vector,
        RedoArm::VectorExtended,
        RedoArm::Document,
        RedoArm::Kv,
        RedoArm::Timeseries,
        RedoArm::Array,
        RedoArm::Crdt,
        RedoArm::Fts,
        RedoArm::Spatial,
        RedoArm::GraphNodeLabel,
        RedoArm::Graph,
        RedoArm::GraphNodeLabelRedo,
    ];
    for arm in all {
        assert_eq!(
            dispatched(arm),
            RedoArm::DISPATCH.contains(&arm),
            "{arm:?} dispatch membership"
        );
    }
}
