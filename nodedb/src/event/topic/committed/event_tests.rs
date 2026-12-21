use super::*;
use crate::event::types::EventSource;
use crate::event::wal_replay_scope::RowSources;
use crate::types::{DatabaseId, Lsn, TenantId, VShardId};

pub(in crate::event::topic::committed) fn publish(topic: &str, payload: &str) -> RedoPublish {
    RedoPublish {
        owner: "trigger/1/notify".into(),
        database_id: 1,
        tenant_id: 1,
        topic: topic.into(),
        payload: payload.into(),
        metadata_floor: 0,
        position: None,
    }
}

pub(in crate::event::topic::committed) fn scope() -> ReplayScope {
    ReplayScope {
        database_id: DatabaseId::new(1),
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(4),
        lsn: Lsn::new(90),
        sources: RowSources::committed_redo(EventSource::User),
        commit_hlc: None,
    }
}

#[test]
fn a_replayed_publish_carries_its_message_and_ordinal_on_its_topic_stream() {
    let mut sequence = 10;
    let events = replayed_publish_events(
        &[publish("feed", "a"), publish("feed", "b")],
        &scope(),
        &mut sequence,
    );
    assert_eq!(events.len(), 2);
    assert_eq!(sequence, 12);
    for event in &events {
        assert_eq!(event.op, WriteOp::Publish);
        assert!(!event.op.is_data_event());
        assert_eq!(event.collection.as_ref(), "topic:feed");
        assert_eq!(event.lsn, Lsn::new(90));
    }
    let second = events[1].new_value.as_deref().map(decode_publish);
    assert_eq!(
        second.and_then(Result::ok),
        Some(CommittedPublish {
            ordinal: 1,
            publish: publish("feed", "b"),
        }),
        "the event holds the message and its place in the record"
    );
}
