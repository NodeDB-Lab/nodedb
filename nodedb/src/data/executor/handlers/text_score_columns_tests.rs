use super::*;

#[test]
fn a_match_scores_a_held_miss_scores_zero_and_an_unheld_row_is_null() {
    assert_eq!(score_value(DocScore::Match(1.5)), serde_json::json!(1.5));
    assert_eq!(score_value(DocScore::Miss), serde_json::json!(0.0));
    assert_eq!(score_value(DocScore::Absent), serde_json::Value::Null);
}
