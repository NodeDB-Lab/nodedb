use super::*;
use crate::engine::kv::sorted_index::value::{
    encode_decimal, encode_float, encode_int, encode_json, encode_text,
};

#[test]
fn integers_past_i64_stay_exact() {
    let past = u64::MAX;
    assert_eq!(
        parse_score_arg(&past.to_string()),
        Some(encode_json(&serde_json::json!(past)))
    );
}

#[test]
fn score_args_encode_like_stored_values() {
    assert_eq!(parse_score_arg("11"), Some(encode_int(11)));
    assert_eq!(parse_score_arg("'11'"), Some(encode_int(11)));
    assert_eq!(parse_score_arg("10.5"), Some(encode_float(10.5)));
    assert_eq!(parse_score_arg("11.0"), Some(encode_int(11)));
    assert_eq!(
        parse_score_arg("9.00"),
        Some(encode_decimal("9.00".parse().expect("decimal")))
    );
    assert_eq!(
        parse_score_arg("10.50"),
        Some(encode_decimal("10.50".parse().expect("decimal")))
    );
    assert_eq!(parse_score_arg("'gold'"), Some(encode_text("gold")));
    assert_eq!(parse_score_arg("NULL"), None);
    assert_eq!(parse_score_arg("*"), None);
}

#[test]
fn function_args_come_from_the_call_and_not_from_a_comment() {
    for sql in [
        "SELECT RANK(real_idx, 'a (b)')",
        "/* (other_idx, 'x') */ SELECT RANK(real_idx, 'a (b)')",
        "SELECT RANK /* (note) */ (real_idx, 'a (b)') -- (end)",
    ] {
        assert_eq!(
            parse_function_args(sql).unwrap(),
            ["real_idx", "'a (b)'"],
            "{sql}"
        );
    }
}
