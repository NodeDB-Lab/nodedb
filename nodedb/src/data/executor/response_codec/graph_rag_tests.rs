use super::*;

fn row(surrogate: Option<u32>) -> GraphRagResult {
    GraphRagResult {
        node_id: "a".into(),
        surrogate,
        rrf_score: 0.5,
        vector_rank: Some(0),
        vector_distance: None,
        hop_distance: Some(1),
    }
}

#[test]
fn named_row_omits_surrogate_and_round_trips() {
    let named = row(None);
    let bytes = zerompk::to_msgpack_vec(&named).expect("encode");
    let json = nodedb_types::json_from_msgpack(&bytes).expect("json");
    assert!(json.get("surrogate").is_none(), "got {json}");
    assert!(json.get("vector_distance").is_some(), "got {json}");
    let back: GraphRagResult = zerompk::from_msgpack(&bytes).expect("decode");
    assert_eq!(back, named);
}

#[test]
fn unnamed_row_carries_its_surrogate_across_the_wire() {
    let unnamed = row(Some(7));
    let bytes = zerompk::to_msgpack_vec(&unnamed).expect("encode");
    let back: GraphRagResult = zerompk::from_msgpack(&bytes).expect("decode");
    assert_eq!(back, unnamed);
}
