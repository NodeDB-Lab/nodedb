use super::*;

fn edge(src: &str, dst: &str) -> (String, String, String, String) {
    (
        src.to_string(),
        "L".to_string(),
        dst.to_string(),
        String::new(),
    )
}

#[test]
fn staged_edges_join_the_stored_edges_of_the_same_node() {
    let stored = vec![NodeIncidentEdges {
        node: "a".to_string(),
        edges: vec![edge("a", "b")],
    }];
    let seen = vec![NodeIncidentEdges {
        node: "a".to_string(),
        edges: vec![edge("a", "b"), edge("c", "a")],
    }];
    assert_eq!(
        union_by_node(&stored, &seen),
        vec![NodeIncidentEdges {
            node: "a".to_string(),
            edges: vec![edge("a", "b"), edge("c", "a")],
        }]
    );
    assert_eq!(union_by_node(&stored, &[]), stored);
}
