use super::{fold_literal_string_concat, parse_single_quoted_literal};

#[test]
fn folds_adjacent_string_concat_literals() {
    let sql = "INSERT INTO log VALUES ('as1' || '_log', 'ok')";
    let folded = fold_literal_string_concat(sql);
    assert_eq!(folded, "INSERT INTO log VALUES ('as1_log', 'ok')");
}

#[test]
fn folds_multiple_concat_segments() {
    let sql = "VALUES ('a' || 'b' || 'c')";
    let folded = fold_literal_string_concat(sql);
    assert_eq!(folded, "VALUES ('abc')");
}

#[test]
fn folds_spaced_concat_operator_segments() {
    let sql = "VALUES ('a' | | 'b')";
    let folded = fold_literal_string_concat(sql);
    assert_eq!(folded, "VALUES ('ab')");
}

#[test]
fn leaves_non_concat_literals_unchanged() {
    let sql = "VALUES ('a', col)";
    let folded = fold_literal_string_concat(sql);
    assert_eq!(folded, sql);
}

#[test]
fn leaves_opaque_regions_unfolded() {
    let sql = "\"'a' || 'b'\" -- 'c' || 'd'\n/* 'e' || 'f' */ $$'g' || 'h'$$, 'i' || 'j'";
    assert_eq!(
        fold_literal_string_concat(sql),
        "\"'a' || 'b'\" -- 'c' || 'd'\n/* 'e' || 'f' */ $$'g' || 'h'$$, 'ij'"
    );
}

#[test]
fn folds_unicode_literals_and_preserves_doubled_quotes() {
    let sql = "VALUES ('雪''猫' || '犬')";
    assert_eq!(fold_literal_string_concat(sql), "VALUES ('雪''猫犬')");
    assert_eq!(
        parse_single_quoted_literal("'雪''猫'", 0),
        Some(("'雪''猫'".len(), "雪'猫".to_string()))
    );
}
