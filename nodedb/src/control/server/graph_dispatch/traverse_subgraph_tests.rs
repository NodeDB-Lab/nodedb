use super::*;

/// The result object keeps each edge property's type, and an edge read
/// without properties carries `{}`.
#[test]
fn the_result_object_keeps_typed_edge_properties() {
    let price = Value::Decimal("12.50".parse().expect("decimal"));
    let walk = SubgraphWalk {
        node_order: vec![("a".to_string(), 0), ("b".to_string(), 1)],
        edges: vec![
            WalkEdge {
                src: "a".into(),
                label: "L".into(),
                dst: "b".into(),
                id: String::new(),
                properties: Some(HashMap::from([("price".to_string(), price.clone())])),
            },
            WalkEdge {
                src: "b".into(),
                label: "L".into(),
                dst: "a".into(),
                id: String::new(),
                properties: None,
            },
        ],
    };
    let Value::Object(mut top) = subgraph_value(walk) else {
        panic!("the result is an object");
    };
    let Some(Value::Array(edges)) = top.remove("edges") else {
        panic!("edges is an array");
    };
    let properties = |index: usize| match &edges[index] {
        Value::Object(edge) => edge.get("properties").cloned(),
        other => panic!("edge {index} is not an object: {other:?}"),
    };
    assert_eq!(
        properties(0),
        Some(Value::Object(HashMap::from([("price".to_string(), price)])))
    );
    assert_eq!(properties(1), Some(Value::Object(HashMap::new())));
    let Some(Value::Array(nodes)) = top.remove("nodes") else {
        panic!("nodes is an array");
    };
    assert_eq!(
        nodes[1],
        Value::Object(HashMap::from([
            ("id".to_string(), Value::String("b".into())),
            ("depth".to_string(), Value::Integer(1)),
        ]))
    );
}
