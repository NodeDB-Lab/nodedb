use super::*;

#[test]
fn edge_row_id_is_stable_and_separated() {
    assert_eq!(edge_row_id("a", "KNOWS", "b"), "a\u{1}KNOWS\u{1}b");
}

#[test]
fn edge_row_id_distinguishes_components() {
    // Same concatenation, different boundaries must not collide.
    assert_ne!(edge_row_id("ab", "K", "c"), edge_row_id("a", "bK", "c"));
}

#[test]
fn label_delta_value_round_trips_as_object() {
    let bytes = graph_label_delta_value(&["Person".to_string(), "User".to_string()]);
    let map = crate::event::deserialize_event_payload(&bytes)
        .expect("label delta must decode as a JSON object");
    let labels = map
        .get("labels")
        .and_then(|v| v.as_array())
        .expect("labels array present");
    let got: Vec<&str> = labels.iter().filter_map(|v| v.as_str()).collect();
    assert_eq!(got, vec!["Person", "User"]);
}

#[test]
fn label_stream_name_has_no_nul() {
    assert!(!GRAPH_LABEL_STREAM.contains('\0'));
    assert_eq!(GRAPH_LABEL_STREAM, "__graph_node_labels__");
}
