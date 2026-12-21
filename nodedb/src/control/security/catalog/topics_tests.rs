use std::sync::Arc;

use super::super::topic_messages::current_time_ms;
use super::*;
use crate::event::cdc::consumer_group::ConsumerGroupDef;
use crate::event::cdc::stream_def::RetentionConfig;

fn catalog() -> (tempfile::TempDir, SystemCatalog) {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog");
    (dir, catalog)
}

fn topic(database_id: DatabaseId, tenant_id: u64, name: &str, max_events: u64) -> TopicDef {
    TopicDef {
        database_id,
        tenant_id,
        name: name.into(),
        retention: RetentionConfig {
            max_events,
            max_age_secs: 3_600,
        },
        owner: "admin".into(),
        created_at: 0,
        last_sequence: 0,
        last_lsn: 0,
        last_epoch: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    }
}

/// Append one message at the Raft entry `(0, index)`.
fn append_at(
    catalog: &SystemCatalog,
    scope: (DatabaseId, u64, &str),
    payload: &str,
    event_time: u64,
    index: u64,
) -> crate::event::topic::TopicMessage {
    catalog
        .append_replicated_topic_message(scope, payload, event_time, (0, index), None)
        .expect("append")
        .expect("the entry appends")
}

/// The apply appends a group's entries in log order: their messages take
/// contiguous sequences, and survive a reopen.
#[test]
fn entry_appends_are_contiguous_and_survive_reopen() {
    let (dir, catalog) = catalog();
    catalog
        .put_ep_topic(&topic(DatabaseId::new(7), 1, "events", 100))
        .expect("topic");
    for index in 1..=16 {
        append_at(
            &catalog,
            (DatabaseId::new(7), 1, "events"),
            &index.to_string(),
            current_time_ms(),
            index,
        );
    }
    let messages = catalog
        .load_ep_topic_messages(DatabaseId::new(7), 1, "events")
        .expect("load");
    assert_eq!(
        messages
            .iter()
            .map(|message| message.sequence)
            .collect::<Vec<_>>(),
        (1..=16).collect::<Vec<_>>()
    );
    drop(catalog);
    let reopened = SystemCatalog::open(&dir.path().join("system.redb")).expect("reopen");
    assert_eq!(
        reopened
            .load_ep_topic_messages(DatabaseId::new(7), 1, "events")
            .expect("reload")
            .len(),
        16
    );
}

#[test]
fn concurrent_creates_have_one_durable_winner_per_scope() {
    let (_dir, catalog) = catalog();
    let catalog = Arc::new(catalog);
    let mut workers = Vec::new();
    for _ in 0..16 {
        let catalog = Arc::clone(&catalog);
        workers.push(std::thread::spawn(move || {
            catalog.create_ep_topic(&topic(DatabaseId::new(7), 1, "events", 100))
        }));
    }
    let successes = workers
        .into_iter()
        .map(|worker| worker.join().expect("worker").expect("create"))
        .filter(|created| *created)
        .count();
    assert_eq!(successes, 1);
    assert_eq!(catalog.load_all_ep_topics().expect("topics").len(), 1);
    assert!(
        catalog
            .create_ep_topic(&topic(DatabaseId::new(8), 1, "events", 100))
            .expect("other database")
    );
    assert!(
        catalog
            .create_ep_topic(&topic(DatabaseId::new(7), 2, "events", 100))
            .expect("other tenant")
    );
}

#[test]
fn catalog_rejects_invalid_or_oversized_topic_names() {
    let (_dir, catalog) = catalog();
    assert!(
        catalog
            .create_ep_topic(&topic(DatabaseId::DEFAULT, 1, "1invalid", 1))
            .is_err()
    );
    assert!(
        catalog
            .create_ep_topic(&topic(DatabaseId::DEFAULT, 1, &"a".repeat(257), 1))
            .is_err()
    );
}

#[test]
fn retention_prunes_messages_without_moving_high_water_marks_backwards() {
    let (_dir, catalog) = catalog();
    catalog
        .put_ep_topic(&topic(DatabaseId::DEFAULT, 1, "events", 2))
        .expect("topic");
    let now = current_time_ms();
    for index in 1..=3 {
        append_at(
            &catalog,
            (DatabaseId::DEFAULT, 1, "events"),
            "{}",
            now,
            index,
        );
    }
    let messages = catalog
        .load_ep_topic_messages(DatabaseId::DEFAULT, 1, "events")
        .expect("load");
    assert_eq!(
        messages
            .iter()
            .map(|message| message.sequence)
            .collect::<Vec<_>>(),
        vec![2, 3]
    );
    let definition = catalog
        .load_all_ep_topics()
        .expect("definitions")
        .pop()
        .expect("definition");
    assert_eq!((definition.last_sequence, definition.last_lsn), (3, 3));
    let replacement = topic(DatabaseId::DEFAULT, 1, "events", 2);
    catalog.put_ep_topic(&replacement).expect("replace");
    let definition = catalog
        .load_all_ep_topics()
        .expect("definitions")
        .pop()
        .expect("definition");
    assert_eq!((definition.last_sequence, definition.last_lsn), (3, 3));
}

#[test]
fn max_age_prunes_expired_messages() {
    let (_dir, catalog) = catalog();
    let mut definition = topic(DatabaseId::DEFAULT, 1, "events", 10);
    definition.retention.max_age_secs = 1;
    catalog.put_ep_topic(&definition).expect("topic");
    append_at(&catalog, (DatabaseId::DEFAULT, 1, "events"), "old", 0, 1);
    assert!(
        catalog
            .load_ep_topic_messages(DatabaseId::DEFAULT, 1, "events")
            .expect("load")
            .is_empty()
    );
    let definition = catalog
        .load_all_ep_topics()
        .expect("definitions")
        .pop()
        .expect("definition");
    assert_eq!((definition.last_sequence, definition.last_lsn), (1, 1));
}

#[test]
fn topic_drop_transaction_removes_topic_groups_and_keeps_stream_groups() {
    let (_dir, catalog) = catalog();
    let database_id = DatabaseId::new(7);
    catalog
        .create_ep_topic(&topic(database_id, 1, "events", 10))
        .expect("create");
    for stream_name in ["topic:events", "events"] {
        catalog
            .put_consumer_group(&ConsumerGroupDef {
                database_id,
                tenant_id: 1,
                name: format!("group_{}", stream_name.replace(':', "_")),
                stream_name: stream_name.into(),
                owner: "admin".into(),
                created_at: 0,
                modification_hlc: nodedb_types::Hlc::ZERO,
            })
            .expect("group");
    }
    append_at(
        &catalog,
        (database_id, 1, "events"),
        "before",
        current_time_ms(),
        1,
    );
    assert_eq!(
        catalog
            .topic_consumer_group_names(database_id, 1, "events")
            .expect("names"),
        vec!["group_topic_events".to_string()],
        "a group on the change stream of the same name is not a topic group"
    );
    assert!(
        catalog
            .delete_ep_topic_with_consumer_groups(database_id, 1, "events")
            .expect("drop")
    );
    assert!(
        catalog
            .load_ep_topic_messages(database_id, 1, "events")
            .expect("messages")
            .is_empty()
    );
    assert!(
        catalog
            .topic_consumer_group_names(database_id, 1, "events")
            .expect("names")
            .is_empty()
    );
    let remaining: Vec<String> = catalog
        .load_all_consumer_groups()
        .expect("groups")
        .into_iter()
        .map(|group| group.stream_name)
        .collect();
    assert_eq!(
        remaining,
        vec!["events".to_string()],
        "DROP TOPIC must keep the change stream's group"
    );
}

#[test]
fn drop_then_recreate_has_a_fresh_durable_lifecycle() {
    let (_dir, catalog) = catalog();
    let database_id = DatabaseId::new(7);
    catalog
        .create_ep_topic(&topic(database_id, 1, "events", 10))
        .expect("create");
    append_at(
        &catalog,
        (database_id, 1, "events"),
        "before",
        current_time_ms(),
        1,
    );
    assert!(
        catalog
            .delete_ep_topic(database_id, 1, "events")
            .expect("drop")
    );
    assert!(
        catalog
            .create_ep_topic(&topic(database_id, 1, "events", 10))
            .expect("recreate")
    );
    let message = append_at(
        &catalog,
        (database_id, 1, "events"),
        "after",
        current_time_ms(),
        1,
    );
    assert_eq!(message.sequence, 1);
    assert_eq!(
        catalog
            .load_ep_topic_messages(database_id, 1, "events")
            .expect("messages")
            .len(),
        1
    );
}

#[test]
fn message_scopes_are_isolated_and_delete_is_atomic_for_one_scope() {
    let (_dir, catalog) = catalog();
    let first = (DatabaseId::new(1), 1, "events");
    let second = (DatabaseId::new(2), 1, "events");
    catalog
        .put_ep_topic(&topic(first.0, first.1, first.2, 10))
        .expect("first topic");
    catalog
        .put_ep_topic(&topic(second.0, second.1, second.2, 10))
        .expect("second topic");
    let now = current_time_ms();
    append_at(&catalog, first, "one", now, 1);
    append_at(&catalog, second, "two", now, 1);
    assert!(
        catalog
            .delete_ep_topic(first.0, first.1, first.2)
            .expect("delete")
    );
    assert!(
        catalog
            .load_ep_topic_messages(first.0, first.1, first.2)
            .expect("first load")
            .is_empty()
    );
    assert_eq!(
        catalog
            .load_ep_topic_messages(second.0, second.1, second.2)
            .expect("second load")
            .len(),
        1
    );
}
