use super::*;

fn record(name: &str, kind: IndexKind, collection: &str, fields: &[&str]) -> StoredIndexRecord {
    StoredIndexRecord {
        database_id: 0,
        tenant_id: 1,
        name: name.to_string(),
        kind,
        collection: collection.to_string(),
        fields: fields.iter().map(|f| f.to_string()).collect(),
        is_active: true,
        state: IndexRecordState::Building,
        analyzer: None,
        fuzzy_default: None,
    }
}

fn names(fields: &[&str]) -> Vec<String> {
    fields.iter().map(|f| f.to_string()).collect()
}

fn docs_set(records: &[StoredIndexRecord]) -> TextFieldSet {
    text_field_set_of(records.iter().filter(|r| r.collection == "docs")).unwrap()
}

#[test]
fn only_full_text_records_of_the_collection_count() {
    let records = vec![
        record("ft_a", IndexKind::FullText, "docs", &["title", "body"]),
        record("ft_b", IndexKind::FullText, "docs", &["body", "abstract"]),
        record("sec", IndexKind::Secondary, "docs", &["author"]),
        record("ft_other", IndexKind::FullText, "notes", &["text"]),
    ];
    assert_eq!(
        docs_set(&records).indexed(),
        names(&["abstract", "body", "title"]).as_slice()
    );
}

#[test]
fn an_inactive_record_still_counts() {
    let mut inactive = record("ft", IndexKind::FullText, "docs", &["title"]);
    inactive.is_active = false;
    assert_eq!(
        docs_set(&[inactive]).indexed(),
        names(&["title"]).as_slice()
    );
}

#[test]
fn a_dropping_record_does_not_count() {
    let mut dropping = record("ft_a", IndexKind::FullText, "docs", &["title", "body"]);
    dropping.state = IndexRecordState::Dropping;
    let kept = record("ft_b", IndexKind::FullText, "docs", &["body"]);
    assert_eq!(
        docs_set(&[dropping, kept]).indexed(),
        names(&["body"]).as_slice()
    );
}

#[test]
fn only_a_ready_record_makes_fields_readable() {
    let mut ready = record("ft_a", IndexKind::FullText, "docs", &["body"]);
    ready.state = IndexRecordState::Ready;
    let building = record("ft_b", IndexKind::FullText, "docs", &["title", "body"]);
    let set = docs_set(&[ready, building]);
    assert_eq!(set.indexed(), names(&["body", "title"]).as_slice());
    assert_eq!(set.readable(), names(&["body"]).as_slice());
}

#[test]
fn no_full_text_record_yields_no_fields() {
    let records = vec![record("sec", IndexKind::Secondary, "docs", &["title"])];
    assert!(docs_set(&records).is_empty());
}

#[test]
fn grouping_reads_each_collection_once() {
    let mut ready = record("ft_a", IndexKind::FullText, "docs", &["body"]);
    ready.state = IndexRecordState::Ready;
    let records = vec![
        ready,
        record("ft_b", IndexKind::FullText, "notes", &["text"]),
        record("sec", IndexKind::Secondary, "users", &["email"]),
    ];
    let grouped = text_field_sets_by_collection(&records).unwrap();
    assert_eq!(grouped.len(), 2);
    assert_eq!(
        grouped.get("docs"),
        Some(&TextFieldSet::all_readable(names(&["body"])))
    );
    assert_eq!(
        grouped.get("notes"),
        Some(&TextFieldSet::new(names(&["text"]), Vec::new()))
    );
}
