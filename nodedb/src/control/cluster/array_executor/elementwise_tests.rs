use super::*;

#[test]
fn the_summary_row_yields_its_flag() {
    let row = nodedb_types::json_to_msgpack(&serde_json::json!({
        "truncated_before_horizon": true
    }))
    .expect("encode");
    assert!(horizon_flag(&row).expect("flag"));
    let cell = nodedb_types::json_to_msgpack(&serde_json::json!({
        "coords": [1], "attrs": [2.0]
    }))
    .expect("encode");
    assert!(horizon_flag(&cell).is_err(), "a cell row is no summary");
}
