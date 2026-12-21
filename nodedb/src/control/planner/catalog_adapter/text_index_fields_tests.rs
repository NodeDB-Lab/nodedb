use super::*;

fn record(
    name: &str,
    kind: IndexKind,
    collection: &str,
    fields: &[&str],
    state: IndexRecordState,
) -> StoredIndexRecord {
    StoredIndexRecord {
        database_id: 0,
        tenant_id: 1,
        name: name.to_string(),
        kind,
        collection: collection.to_string(),
        fields: fields.iter().map(|f| f.to_string()).collect(),
        is_active: true,
        state,
        analyzer: None,
        fuzzy_default: None,
    }
}

#[test]
fn fields_split_by_record_state() {
    let records = vec![
        record(
            "ft_a",
            IndexKind::FullText,
            "docs",
            &["title", "body"],
            IndexRecordState::Ready,
        ),
        record(
            "ft_b",
            IndexKind::FullText,
            "docs",
            &["body", "abstract"],
            IndexRecordState::Building,
        ),
        record(
            "ft_c",
            IndexKind::FullText,
            "docs",
            &["notes"],
            IndexRecordState::Dropping,
        ),
        record(
            "ft_d",
            IndexKind::FullText,
            "other",
            &["text"],
            IndexRecordState::Ready,
        ),
        record(
            "vec",
            IndexKind::Vector,
            "docs",
            &["embedding"],
            IndexRecordState::Ready,
        ),
    ];
    assert_eq!(
        text_index_fields(&records, "docs"),
        TextIndexFields {
            ready: vec!["body".into(), "title".into()],
            building: vec!["abstract".into()],
        }
    );
}

#[test]
fn a_collection_without_records_declares_nothing() {
    assert_eq!(text_index_fields(&[], "docs"), TextIndexFields::default());
}
