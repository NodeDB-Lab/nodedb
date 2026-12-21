use super::*;

#[test]
fn a_listed_row_takes_its_group_source_and_others_keep_none() {
    let mut groups = group_rows(
        EventSource::Trigger,
        [
            ("orders".to_string(), "o-body".to_string()),
            ("orders".to_string(), "o-body".to_string()),
        ],
    );
    groups.extend(whole_collections(
        EventSource::Trigger,
        ["audit".to_string()],
    ));
    let index = RowSourceIndex::new(&groups);

    assert_eq!(
        index.source_of("orders", "o-body"),
        Some(EventSource::Trigger)
    );
    assert_eq!(index.source_of("orders", "o-client"), None);
    assert_eq!(index.source_of("audit", "any"), Some(EventSource::Trigger));
    assert_eq!(groups[0].rows, vec!["o-body".to_string()]);
}

#[test]
fn a_group_with_an_unknown_code_is_skipped() {
    let index = RowSourceIndex::new(&[RedoRowSource {
        collection: "c".into(),
        event_source: 0,
        rows: Vec::new(),
    }]);
    assert!(index.is_empty());
}
