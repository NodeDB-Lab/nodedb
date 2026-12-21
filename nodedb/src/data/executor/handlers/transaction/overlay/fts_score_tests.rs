use super::earliest_contiguous_match;

fn words(text: &str) -> Vec<String> {
    text.split(' ').map(str::to_string).collect()
}

#[test]
fn finds_the_earliest_contiguous_run() {
    let tokens = words("a b c b c");
    assert_eq!(earliest_contiguous_match(&tokens, &words("b c")), Some(1));
    assert_eq!(earliest_contiguous_match(&tokens, &words("c a")), None);
    assert_eq!(earliest_contiguous_match(&tokens, &[]), None);
}
