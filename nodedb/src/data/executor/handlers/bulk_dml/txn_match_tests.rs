use super::*;
use nodedb_types::Surrogate;

fn key(surrogate: u32) -> StorageKey {
    StorageKey::for_surrogate(Surrogate::new(surrogate))
}

fn edge_body(from: &str, to: &str) -> Vec<u8> {
    let mut obj = std::collections::HashMap::new();
    obj.insert(
        "_from".to_string(),
        nodedb_types::Value::String(from.to_string()),
    );
    obj.insert(
        "_to".to_string(),
        nodedb_types::Value::String(to.to_string()),
    );
    nodedb_types::value_to_msgpack(&nodedb_types::Value::Object(obj)).expect("encode")
}

fn edge(surrogate: u32, from: &str, to: &str) -> OllpPredictedEdge {
    OllpPredictedEdge {
        surrogate,
        from: from.to_string(),
        to: to.to_string(),
        label: None,
    }
}

#[test]
fn prediction_holds_on_exactly_the_predicted_rows() {
    let rows = vec![(key(2), edge_body("a", "b")), (key(1), edge_body("c", "d"))];
    let surrogates = Some(vec![1, 2]);
    let edges = Some(vec![edge(1, "c", "d"), edge(2, "a", "b")]);
    let prediction = TxnPrediction::of(&surrogates, &edges).expect("prediction");
    assert!(prediction.holds(&rows));
}

#[test]
fn prediction_fails_on_an_extra_row() {
    let rows = vec![(key(1), edge_body("c", "d")), (key(3), edge_body("e", "f"))];
    let surrogates = Some(vec![1]);
    let prediction = TxnPrediction::of(&surrogates, &None).expect("prediction");
    assert!(!prediction.holds(&rows));
}

#[test]
fn prediction_fails_on_a_moved_implicit_edge() {
    let rows = vec![(key(1), edge_body("c", "z"))];
    let surrogates = Some(vec![1]);
    let edges = Some(vec![edge(1, "c", "d")]);
    let prediction = TxnPrediction::of(&surrogates, &edges).expect("prediction");
    assert!(!prediction.holds(&rows));
}

#[test]
fn a_plan_without_surrogates_carries_no_prediction() {
    assert!(TxnPrediction::of(&None, &None).is_none());
}
