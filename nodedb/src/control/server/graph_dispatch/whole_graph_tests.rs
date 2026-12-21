use super::*;

fn edge(src: &str, dst: &str) -> AlgoEdge {
    AlgoEdge {
        src: src.into(),
        label: "l".into(),
        dst: dst.into(),
        weight: 1.0,
        edge_id: String::new(),
    }
}

fn parallel_edge(src: &str, dst: &str, id: &str, weight: f64) -> AlgoEdge {
    AlgoEdge {
        src: src.into(),
        label: "l".into(),
        dst: dst.into(),
        weight,
        edge_id: id.into(),
    }
}

#[test]
fn parallel_edges_with_distinct_ids_stay_separate_across_owners() {
    let merged = merge_edge_parts(
        vec![
            part(&[parallel_edge("a", "b", "e1", 2.0)]),
            part(&[
                parallel_edge("a", "b", "e1", 2.0),
                parallel_edge("a", "b", "e2", 5.0),
            ]),
        ],
        10,
    )
    .expect("merge");
    assert_eq!(merged.len(), 2);
    assert_eq!(merged[0].edge_id, "e1");
    assert_eq!(merged[1].edge_id, "e2");
}

fn part(edges: &[AlgoEdge]) -> Payload {
    Payload::from_vec(zerompk::to_msgpack_vec(&edges.to_vec()).expect("encode part"))
}

#[test]
fn owners_union_into_one_sorted_edge_set() {
    let merged = merge_edge_parts(
        vec![
            part(&[edge("b", "c"), edge("a", "b")]),
            Payload::from_vec(Vec::new()),
            part(&[edge("a", "b"), edge("c", "a")]),
        ],
        10,
    )
    .expect("merge");
    let keys: Vec<(String, String)> = merged.into_iter().map(|e| (e.src, e.dst)).collect();
    assert_eq!(
        keys,
        vec![
            ("a".to_string(), "b".to_string()),
            ("b".to_string(), "c".to_string()),
            ("c".to_string(), "a".to_string()),
        ]
    );
}

#[test]
fn a_graph_past_the_cap_is_refused_with_its_edge_count() {
    let error = merge_edge_parts(
        vec![part(&[edge("a", "b"), edge("b", "c"), edge("c", "d")])],
        2,
    )
    .expect_err("three edges exceed a cap of two");
    assert!(matches!(
        error,
        crate::Error::LimitExceeded {
            limit_name: "graph.max_gathered_algo_edges",
            value: 3,
            max: 2,
        }
    ));
}
