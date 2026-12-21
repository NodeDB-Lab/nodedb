use super::*;

#[test]
fn cross_shard_identity_is_superuser() {
    let id = cross_shard_identity(TenantId::new(5));
    assert!(id.is_superuser());
    assert_eq!(id.tenant_id, TenantId::new(5));
    assert_eq!(id.username, "_system_cross_shard");
}

#[test]
fn positional_request_encoding_is_refused() {
    #[derive(zerompk::ToMessagePack)]
    struct PositionalRequest {
        sql: String,
        tenant_id: u64,
        source_vshard: u32,
        source_lsn: u64,
        source_sequence: u64,
        cascade_depth: u32,
        source_collection: String,
        target_vshard: u32,
    }
    let payload = zerompk::to_msgpack_vec(&PositionalRequest {
        sql: "INSERT INTO audit VALUES (1)".into(),
        tenant_id: 7,
        source_vshard: 3,
        source_lsn: 1500,
        source_sequence: 42,
        cascade_depth: 1,
        source_collection: "orders".into(),
        target_vshard: 9,
    })
    .unwrap();
    assert!(decode_write_request(&payload).is_err());
}

#[test]
fn malformed_request_fails_closed() {
    assert!(decode_write_request(&[0xc1]).is_err());
}

#[test]
fn build_response_roundtrip() {
    let resp = CrossShardWriteResponse::ok(1500);
    let payload = zerompk::to_msgpack_vec(&resp).unwrap();
    let env = VShardEnvelope::new(VShardMessageType::CrossShardEventAck, 1, 2, 7, payload);
    let bytes = env.to_bytes();
    let decoded = VShardEnvelope::from_bytes(&bytes).unwrap();
    assert_eq!(decoded.msg_type, VShardMessageType::CrossShardEventAck);
    let decoded_resp: CrossShardWriteResponse = zerompk::from_msgpack(&decoded.payload).unwrap();
    assert!(decoded_resp.success);
    assert_eq!(decoded_resp.source_lsn, 1500);
}

/// A receiver over a shared state whose change stream has `journal`.
struct NotifyHarness {
    receiver: CrossShardReceiver,
    state: Arc<SharedState>,
    journal: Arc<crate::control::change_stream::ChangeJournal>,
    _sides: Vec<crate::bridge::dispatch::CoreChannelDataSide>,
}

fn notify_receiver(dir: &std::path::Path) -> NotifyHarness {
    use crate::control::change_stream::ChangeJournal;

    let wal = Arc::new(crate::wal::WalManager::open_for_testing(&dir.join("wal")).expect("wal"));
    let (dispatcher, sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    let journal =
        Arc::new(ChangeJournal::open(&dir.join("journal"), 1 << 10).expect("open journal"));
    state
        .change_stream
        .attach_journal(Arc::clone(&journal))
        .expect("attach the journal");
    let dedup = Arc::new(CrossShardDedup::open(&dir.join("dedup")).expect("open dedup"));
    let receiver = CrossShardReceiver::new(
        dedup,
        Arc::clone(&state),
        Arc::new(CrossShardMetrics::new()),
        2,
    );
    NotifyHarness {
        receiver,
        state,
        journal,
        _sides: sides,
    }
}

/// The envelope of a run of group 3's entry 1 with `events` changes.
fn notify_request(partition_kind: u8, events: u64) -> Vec<u8> {
    use super::super::types::NotifyChange;
    use crate::event::cdc::CdcOffset;

    let msg = NotifyBroadcastMsg {
        source_node: 1,
        partition_kind,
        partition_id: 3,
        after: CdcOffset::whole_index(0),
        through: CdcOffset::whole_index(1),
        changes: (1..=events)
            .map(|ordinal| NotifyChange {
                position: CdcOffset::data_event(0, 1, ordinal),
                tenant_id: 1,
                database_id: crate::types::DatabaseId::DEFAULT.as_u64(),
                collection: "orders".into(),
                document_id: format!("row-{ordinal}"),
                operation: "INSERT".into(),
                timestamp_ms: 1,
                lsn: 1,
            })
            .collect(),
        probe: false,
    };
    let payload = zerompk::to_msgpack_vec(&msg).expect("encode the run");
    VShardEnvelope::new(VShardMessageType::NotifyBroadcast, 1, 2, 0, payload).to_bytes()
}

fn notify_reply_of(bytes: &[u8]) -> NotifyBroadcastReply {
    let envelope = VShardEnvelope::from_bytes(bytes).expect("a reply envelope");
    assert_eq!(envelope.msg_type, VShardMessageType::NotifyBroadcastAck);
    zerompk::from_msgpack(&envelope.payload).expect("a reply")
}

/// A run the journal does not write answers `Refused`, never `Taken`,
/// and reports the position the node held before. Failures in a row
/// mark the node not ready. The run sent again once the journal
/// recovers answers `Taken` with the run's position, and publishes
/// once. A third send, as after a lost ack, answers `Taken` and
/// publishes nothing. A probe answers the position and takes nothing.
#[tokio::test]
async fn a_refused_change_run_answers_a_refusal_and_lands_once_when_resent() {
    use crate::control::change_stream::stream::journal_debt::HALT_FAILURES;
    use crate::event::cdc::CdcOffset;

    let dir = tempfile::tempdir().expect("tempdir");
    let NotifyHarness {
        receiver,
        state,
        journal,
        _sides,
    } = notify_receiver(dir.path());
    let request = notify_request(super::super::types::NOTIFY_PARTITION_GROUP, 3);

    journal.fail_next_persists_for_test(HALT_FAILURES);
    for _ in 0..HALT_FAILURES {
        let refused = notify_reply_of(&receiver.handle_envelope(request.clone()).await);
        assert!(
            matches!(refused.answer, NotifyAnswer::Refused { .. }),
            "{refused:?}"
        );
        assert_eq!(refused.through, None, "the node holds nothing of the group");
    }
    assert!(state.metadata_apply_wedge.is_wedged());
    assert_eq!(state.change_stream.events_published(), 0);

    let taken = notify_reply_of(&receiver.handle_envelope(request.clone()).await);
    assert_eq!(taken.answer, NotifyAnswer::Taken);
    assert_eq!(taken.through, Some(CdcOffset::whole_index(1)));
    assert!(!state.metadata_apply_wedge.is_wedged());
    assert_eq!(state.change_stream.events_published(), 3);

    let again = notify_reply_of(&receiver.handle_envelope(request).await);
    assert_eq!(again, taken);
    assert_eq!(
        state.change_stream.events_published(),
        3,
        "a resent run publishes once"
    );

    let probe = NotifyBroadcastMsg::probe(1, crate::control::change_stream::ChangePartition(3));
    let payload = zerompk::to_msgpack_vec(&probe).expect("encode the probe");
    let request =
        VShardEnvelope::new(VShardMessageType::NotifyBroadcast, 1, 2, 0, payload).to_bytes();
    let answered = notify_reply_of(&receiver.handle_envelope(request).await);
    assert_eq!(answered, taken, "a probe answers the position");
}

/// A run no node can take answers `Rejected`: an unknown partition kind,
/// or a payload that does not decode.
#[tokio::test]
async fn a_change_run_no_node_can_take_is_rejected() {
    let dir = tempfile::tempdir().expect("tempdir");
    let harness = notify_receiver(dir.path());
    let (receiver, state) = (&harness.receiver, &harness.state);
    let unknown = notify_reply_of(&receiver.handle_envelope(notify_request(9, 1)).await);
    assert!(matches!(unknown.answer, NotifyAnswer::Rejected { .. }));
    let garbage =
        VShardEnvelope::new(VShardMessageType::NotifyBroadcast, 1, 2, 0, vec![0xc1]).to_bytes();
    let malformed = notify_reply_of(&receiver.handle_envelope(garbage).await);
    assert!(matches!(malformed.answer, NotifyAnswer::Rejected { .. }));
    assert_eq!(state.change_stream.events_published(), 0);
}
