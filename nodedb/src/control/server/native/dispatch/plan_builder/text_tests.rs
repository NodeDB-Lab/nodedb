use nodedb_types::text_search::QueryMode;

use super::*;

#[test]
fn absent_options_take_the_trait_default() {
    assert_eq!(
        search_params(&TextFields::default()),
        TextSearchParams::default()
    );
}

#[test]
fn named_options_reach_the_params() {
    let fields = TextFields {
        text_mode: Some(QueryMode::And),
        fuzzy: Some(true),
        ..Default::default()
    };
    assert_eq!(
        search_params(&fields),
        TextSearchParams {
            mode: QueryMode::And,
            fuzzy: true,
        }
    );
}
