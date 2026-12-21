use super::*;

#[test]
fn matching_parens() {
    assert_eq!(find_matching_paren("(a, b)", 0), Some(5));
    assert_eq!(find_matching_paren("((a))", 0), Some(4));
    assert_eq!(find_matching_paren("(", 0), None);
    assert_eq!(find_matching_paren("('a ) b', 2)", 0), Some(11));
    assert_eq!(find_matching_paren("(/* ) */ 1)", 0), Some(10));
    assert_eq!(find_matching_paren("(/* /* ) */ */ 1)", 0), Some(16));
    assert_eq!(find_matching_paren("($$ ) $$, 1)", 0), Some(11));
    assert_eq!(find_matching_paren("('unterminated)", 0), None);
}

#[test]
fn non_ascii_text_inside_parens_does_not_panic() {
    for s in ["(é)", "(café, 'a ) b')", "(x -- é\n)"] {
        assert_eq!(find_matching_paren(s, 0), Some(s.len() - 1), "{s}");
    }
}
