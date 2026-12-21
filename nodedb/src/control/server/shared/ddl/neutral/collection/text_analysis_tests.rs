use super::*;

fn record(
    name: &str,
    analyzer: Option<&str>,
    fuzzy_default: Option<bool>,
    state: IndexRecordState,
) -> StoredIndexRecord {
    StoredIndexRecord {
        database_id: 0,
        tenant_id: 1,
        name: name.to_string(),
        kind: IndexKind::FullText,
        collection: "docs".to_string(),
        fields: vec!["body".to_string()],
        is_active: true,
        state,
        analyzer: analyzer.map(str::to_string),
        fuzzy_default,
    }
}

#[test]
fn the_collection_takes_the_analysis_its_records_name() {
    let records = [
        record("plain", None, None, IndexRecordState::Ready),
        record(
            "german",
            Some("german"),
            Some(true),
            IndexRecordState::Ready,
        ),
    ];
    assert_eq!(
        analysis_of(&records).unwrap(),
        (Some("german".to_string()), true)
    );
    assert_eq!(analysis_of(std::iter::empty()).unwrap(), (None, false));
}

/// Two records that name different values are refused, never resolved
/// by which one comes first.
#[test]
fn records_that_disagree_are_refused() {
    let analyzers = [
        record("german", Some("german"), None, IndexRecordState::Ready),
        record("english", Some("english"), None, IndexRecordState::Ready),
    ];
    let refused = analysis_of(&analyzers).unwrap_err().to_string();
    assert!(
        refused.contains("german") && refused.contains("english"),
        "{refused}"
    );
    let fuzzy = [
        record("on", None, Some(true), IndexRecordState::Ready),
        record("off", None, Some(false), IndexRecordState::Building),
    ];
    assert!(analysis_of(&fuzzy).is_err());
}

fn put(record: StoredIndexRecord) -> CatalogEntry {
    CatalogEntry::PutIndexRecord(Box::new(record))
}

/// Two CREATE SEARCH INDEX statements of one transaction that name
/// different analyzers: the second statement's check reads the first
/// statement's buffered record through the session overlay and refuses.
#[tokio::test]
async fn a_buffered_record_of_the_same_transaction_conflicts() {
    use crate::control::server::shared::session::{conn_scope, ddl_buffer};

    let catalog = SystemCatalog::open_in_memory().unwrap();
    conn_scope::scoped(async {
        ddl_buffer::activate();
        assert!(ddl_buffer::try_buffer(put(record(
            "first",
            Some("german"),
            Some(true),
            IndexRecordState::Building,
        ))));
        let records = catalog
            .list_index_records_for_collection(0, 1, "docs")
            .unwrap();
        assert!(analysis_conflict(&records, "docs", Some("english"), None).is_some());
        assert!(analysis_conflict(&records, "docs", None, Some(false)).is_some());
        assert_eq!(
            analysis_conflict(&records, "docs", Some("german"), Some(true)),
            None
        );
    })
    .await;
}

/// COMMIT checks the buffered entries in order against the committed
/// records, so a batch whose records disagree never lands.
#[test]
fn a_batch_whose_records_disagree_is_refused() {
    let catalog = SystemCatalog::open_in_memory().unwrap();
    let first = put(record(
        "first",
        Some("german"),
        None,
        IndexRecordState::Building,
    ));
    let second = put(record(
        "second",
        Some("english"),
        None,
        IndexRecordState::Building,
    ));
    assert!(check_entries([&first, &second], &catalog).is_err());
    let same = put(record(
        "second",
        Some("german"),
        None,
        IndexRecordState::Building,
    ));
    check_entries([&first, &same], &catalog).unwrap();
    // A record that replaces one of the same name checks against the
    // others only.
    let replaced = put(record(
        "first",
        Some("english"),
        None,
        IndexRecordState::Ready,
    ));
    check_entries([&first, &replaced], &catalog).unwrap();
    // A record dropped earlier in the batch names nothing.
    let dropped = CatalogEntry::DeleteIndexRecord {
        database_id: 0,
        tenant_id: 1,
        name: "first".to_string(),
        collection: "docs".to_string(),
        kind: IndexKind::FullText,
    };
    check_entries([&first, &dropped, &second], &catalog).unwrap();
}

#[test]
fn a_dropping_record_names_no_analysis() {
    let records = [record(
        "german",
        Some("german"),
        Some(true),
        IndexRecordState::Dropping,
    )];
    assert_eq!(analysis_of(&records).unwrap(), (None, false));
    assert_eq!(
        analysis_conflict(&records, "docs", Some("english"), Some(false)),
        None
    );
}

/// A second CREATE that names another analyzer is refused. One that
/// names the same analyzer, or none, joins.
#[test]
fn a_second_index_with_another_analyzer_is_refused() {
    let records = [record(
        "first",
        Some("german"),
        None,
        IndexRecordState::Ready,
    )];
    let refused = analysis_conflict(&records, "docs", Some("english"), None)
        .expect("another analyzer conflicts");
    assert!(
        refused.contains("german") && refused.contains("english"),
        "{refused}"
    );
    assert_eq!(
        analysis_conflict(&records, "docs", Some("german"), None),
        None
    );
    assert_eq!(analysis_conflict(&records, "docs", None, None), None);
    assert_eq!(
        analysis_conflict(&records, "other", Some("english"), None),
        None,
        "another collection's records never conflict"
    );
}

/// Records that replace every held record of their names agree with the
/// result, whatever the held records named. A held record left in place
/// still counts.
#[test]
fn replacement_checks_the_resulting_records() {
    let held = [
        record("a", Some("german"), None, IndexRecordState::Ready),
        record("b", Some("german"), None, IndexRecordState::Ready),
    ];
    let a = record("a", Some("english"), None, IndexRecordState::Ready);
    let b = record("b", Some("english"), None, IndexRecordState::Ready);
    assert_eq!(replacement_conflict(&held, &[&a, &b], "docs"), None);
    let refused = replacement_conflict(&held, &[&a], "docs").expect("b stays german");
    assert!(
        refused.contains("german") && refused.contains("english"),
        "{refused}"
    );
    let c = record("c", Some("english"), None, IndexRecordState::Ready);
    assert!(replacement_conflict(&held, &[&a, &b, &c], "docs").is_none());
    assert!(replacement_conflict(&held, &[&c], "docs").is_some());
}

#[test]
fn analyses_disagree_only_on_named_values() {
    let german = record("a", Some("german"), Some(true), IndexRecordState::Ready);
    let english = record("b", Some("english"), None, IndexRecordState::Ready);
    let unnamed = record("c", None, None, IndexRecordState::Ready);
    let fuzzy_off = record("d", None, Some(false), IndexRecordState::Ready);
    assert!(analyses_disagree(&german, &english));
    assert!(analyses_disagree(&german, &fuzzy_off));
    assert!(!analyses_disagree(&german, &unnamed));
    assert!(!analyses_disagree(&english, &fuzzy_off));
}

#[test]
fn a_second_index_with_another_fuzzy_default_is_refused() {
    let records = [record("first", None, Some(true), IndexRecordState::Ready)];
    assert!(analysis_conflict(&records, "docs", None, Some(false)).is_some());
    assert_eq!(analysis_conflict(&records, "docs", None, Some(true)), None);
}
