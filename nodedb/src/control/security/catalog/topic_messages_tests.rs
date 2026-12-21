use super::*;
use crate::event::cdc::stream_def::RetentionConfig;

fn catalog_with_topic() -> (tempfile::TempDir, SystemCatalog) {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog");
    catalog
        .put_ep_topic(&TopicDef {
            database_id: DatabaseId::DEFAULT,
            tenant_id: 1,
            name: "events".into(),
            retention: RetentionConfig {
                max_events: 100,
                max_age_secs: 3_600,
            },
            owner: "admin".into(),
            created_at: 0,
            last_sequence: 0,
            last_lsn: 0,
            last_epoch: 0,
            modification_hlc: nodedb_types::Hlc::ZERO,
        })
        .expect("put topic");
    (dir, catalog)
}

#[test]
fn a_redelivered_entry_appends_nothing_twice() {
    let (_dir, catalog) = catalog_with_topic();
    let append = |index| {
        catalog
            .append_replicated_topic_message(
                (DatabaseId::DEFAULT, 1, "events"),
                "{}",
                current_time_ms(),
                (0, index),
                None,
            )
            .expect("append")
    };
    let first = append(10).expect("first entry appends");
    let second = append(11).expect("second entry appends");
    assert_eq!((first.sequence, first.lsn), (1, 10));
    assert_eq!((second.sequence, second.lsn), (2, 11));
    assert!(append(11).is_none());
    assert!(append(10).is_none());
    let messages = catalog
        .load_ep_topic_messages(DatabaseId::DEFAULT, 1, "events")
        .expect("load");
    assert_eq!(messages.len(), 2);
}

#[test]
fn a_higher_epoch_appends_at_a_lower_index() {
    let (_dir, catalog) = catalog_with_topic();
    let append = |epoch, index| {
        catalog
            .append_replicated_topic_message(
                (DatabaseId::DEFAULT, 1, "events"),
                "{}",
                current_time_ms(),
                (epoch, index),
                None,
            )
            .expect("append")
    };
    assert!(append(0, 500).is_some());
    let moved = append(7, 2).expect("new group's entry appends");
    assert_eq!((moved.epoch, moved.lsn, moved.sequence), (7, 2, 2));
}

/// A committed message delivered again, by a later lease holder at a
/// later entry, appends nothing.
#[test]
fn a_committed_message_is_appended_once_per_origin() {
    let (_dir, catalog) = catalog_with_topic();
    let origin = PublishOrigin {
        partition: 3,
        position: crate::event::cdc::CdcOffset::data_event(0, 40, 1),
    };
    let replicated = |index| {
        catalog
            .append_replicated_topic_message(
                (DatabaseId::DEFAULT, 1, "events"),
                "{}",
                current_time_ms(),
                (0, index),
                Some(&origin),
            )
            .expect("append")
    };
    assert!(replicated(10).is_some());
    assert!(replicated(11).is_none(), "a second entry of one origin");
    let messages = catalog
        .load_ep_topic_messages(DatabaseId::DEFAULT, 1, "events")
        .expect("load");
    assert_eq!(messages.len(), 1);
}
