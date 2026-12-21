use super::*;

#[test]
fn a_busy_index_is_not_in_prerequisite_state() {
    assert!(matches!(
        Error::from(GraphError::RebuildInProgress),
        Error::ObjectNotInPrerequisiteState { .. }
    ));
}

#[test]
fn an_exhausted_id_space_is_a_graph_storage_fault() {
    assert!(matches!(
        Error::from(GraphError::NodeOverflow { used: 1 }),
        Error::Storage { ref engine, .. } if engine == "graph"
    ));
}
