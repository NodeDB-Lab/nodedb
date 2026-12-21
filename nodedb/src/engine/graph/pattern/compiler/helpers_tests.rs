use super::*;

#[test]
fn keyword_inside_a_literal_or_group_is_not_found() {
    let text = "a = 'x RETURN y' AND f(RETURN) RETURN b";
    let mask = top_level_mask(text);
    let hits = find_keyword_all(text, &mask, "RETURN");
    assert_eq!(hits.len(), 1);
    assert_eq!(&text[hits[0].0..], "RETURN b");
}

#[test]
fn field_named_like_a_keyword_is_not_found() {
    let text = "RETURN a.limit, is_where";
    let mask = top_level_mask(text);
    assert!(find_keyword_all(text, &mask, "LIMIT").is_empty());
    assert!(find_keyword_all(text, &mask, "WHERE").is_empty());
}

#[test]
fn phrase_matches_across_any_whitespace() {
    let text = "RETURN a ORDER\n  BY a";
    let mask = top_level_mask(text);
    assert_eq!(find_keyword_all(text, &mask, "ORDER BY").len(), 1);
}

#[test]
fn operator_inside_a_literal_is_skipped() {
    assert_eq!(find_top_level_operator("a.n = 'x<y'"), Some((4, "=")));
    assert_eq!(find_top_level_operator("a.n <= 3"), Some((4, "<=")));
}

#[test]
fn single_quoted_requires_one_whole_string() {
    assert_eq!(single_quoted("'it''s'").as_deref(), Some("it's"));
    assert_eq!(single_quoted("'open"), None);
    assert_eq!(single_quoted("'a' b"), None);
    assert_eq!(single_quoted("'ab''"), None);
}
