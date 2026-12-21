use super::*;

fn text_record(fields: &[&str], state: IndexRecordState) -> StoredIndexRecord {
    StoredIndexRecord {
        database_id: 0,
        tenant_id: 1,
        name: "docs_text".into(),
        kind: IndexKind::FullText,
        collection: "docs".into(),
        fields: fields.iter().map(|f| f.to_string()).collect(),
        is_active: true,
        state,
        analyzer: None,
        fuzzy_default: None,
    }
}

fn analyzed(name: &str, analyzer: &str) -> StoredIndexRecord {
    StoredIndexRecord {
        name: name.into(),
        analyzer: Some(analyzer.into()),
        ..text_record(&["body"], IndexRecordState::Ready)
    }
}

/// A fresh collection takes every row from the re-issue, so its record
/// lands `Ready`.
#[test]
fn a_fresh_collection_needs_no_text_build() {
    let record = text_record(&["body"], IndexRecordState::Ready);
    assert!(!needs_text_build(&record, None, true));
}

/// A backed-up record whose build never finished builds again.
#[test]
fn a_building_record_builds() {
    let record = text_record(&["body"], IndexRecordState::Building);
    assert!(needs_text_build(&record, None, true));
}

/// A collection the destination held builds, unless it already holds
/// this record `Ready` with the same fields.
#[test]
fn a_held_collection_builds_unless_the_record_is_already_ready() {
    let record = text_record(&["body"], IndexRecordState::Ready);
    assert!(needs_text_build(&record, None, false));
    let same = text_record(&["body"], IndexRecordState::Ready);
    assert!(!needs_text_build(&record, Some(&same), false));
    let other_fields = text_record(&["title"], IndexRecordState::Ready);
    assert!(needs_text_build(&record, Some(&other_fields), false));
    let building = text_record(&["body"], IndexRecordState::Building);
    assert!(needs_text_build(&record, Some(&building), false));
}

/// Replaced records that disagree with the backup go first. A replaced
/// record that agrees, and a record the backup does not replace, stay.
#[test]
fn replaced_records_that_disagree_are_removed_first() {
    let held = [
        analyzed("a", "german"),
        analyzed("b", "german"),
        analyzed("c", "english"),
        StoredIndexRecord {
            name: "d".into(),
            ..text_record(&["body"], IndexRecordState::Ready)
        },
    ];
    let puts = [
        analyzed("a", "english"),
        analyzed("b", "english"),
        analyzed("c", "english"),
        analyzed("d", "english"),
    ];
    let removed: Vec<&str> = removals_first(&held, &puts)
        .map(|record| record.name.as_str())
        .collect();
    assert_eq!(removed, ["a", "b"]);
    assert_eq!(removals_first(&held, &puts[2..]).count(), 0);
}
