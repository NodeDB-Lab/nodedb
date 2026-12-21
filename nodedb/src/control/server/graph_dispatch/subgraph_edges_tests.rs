use super::*;

fn row(source: &str, label: &str, neighbor: &str) -> NeighborRow {
    NeighborRow {
        src: source.into(),
        label: label.into(),
        node: neighbor.into(),
        id: String::new(),
        properties: None,
        weight: None,
    }
}

fn edge(src: &str, label: &str, dst: &str) -> WalkEdge {
    WalkEdge {
        src: src.into(),
        label: label.into(),
        dst: dst.into(),
        id: String::new(),
        properties: None,
    }
}

#[test]
fn incoming_rows_keep_physical_orientation() {
    let mut edges = PhysicalEdges::default();
    edges.record(vec![row("b", "LINK", "a")], EdgeOrientation::In);
    assert_eq!(edges.into_vec(), vec![edge("a", "LINK", "b")]);
}

#[test]
fn reciprocal_edges_stay_distinct_and_self_loops_appear_once() {
    let mut edges = PhysicalEdges::default();
    edges.record(
        vec![row("a", "LINK", "b"), row("a", "SELF", "a")],
        EdgeOrientation::Out,
    );
    // The same physical edges, seen from their other endpoint.
    edges.record(
        vec![row("b", "LINK", "a"), row("a", "SELF", "a")],
        EdgeOrientation::In,
    );
    // The reverse edge `b -> a`, seen from `b`.
    edges.record(vec![row("b", "LINK", "a")], EdgeOrientation::Out);
    assert_eq!(
        edges.into_vec(),
        vec![
            edge("a", "LINK", "b"),
            edge("a", "SELF", "a"),
            edge("b", "LINK", "a"),
        ]
    );
}

#[test]
fn a_recorded_edge_keeps_its_properties() {
    let mut edges = PhysicalEdges::default();
    let mut with_properties = row("b", "LINK", "a");
    with_properties.properties = Some(HashMap::from([("w".to_string(), Value::Integer(3))]));
    edges.record(vec![with_properties], EdgeOrientation::In);
    let recorded = edges.into_vec();
    assert_eq!(recorded[0].src, "a");
    assert_eq!(
        recorded[0]
            .properties
            .as_ref()
            .and_then(|p| p.get("w").cloned()),
        Some(Value::Integer(3))
    );
}

#[test]
fn both_runs_an_outgoing_then_an_incoming_pass() {
    let passes: Vec<Direction> = EdgeOrientation::passes(Direction::Both)
        .iter()
        .map(|pass| pass.direction())
        .collect();
    assert_eq!(passes, vec![Direction::Out, Direction::In]);
}
