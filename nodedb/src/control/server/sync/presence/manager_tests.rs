use super::*;
use nodedb_types::sync::wire::{PresenceBroadcastMsg, PresenceLeaveMsg};

fn setup() -> (
    PresenceManager,
    mpsc::Receiver<PresenceFrame>,
    mpsc::Receiver<PresenceFrame>,
) {
    let config = PresenceConfig::default();
    let mut mgr = PresenceManager::new(config);

    let (tx1, rx1) = mpsc::channel(64);
    let (tx2, rx2) = mpsc::channel(64);
    mgr.register_session("s1".into(), SessionSender::new(tx1));
    mgr.register_session("s2".into(), SessionSender::new(tx2));

    (mgr, rx1, rx2)
}

#[test]
fn update_broadcasts_to_others() {
    let (mut mgr, _rx1, mut rx2) = setup();

    let outbound = mgr.handle_update(
        "s1",
        "alice",
        TenantId::new(1),
        DatabaseId::DEFAULT,
        &PresenceUpdateMsg {
            channel: "doc:d1".into(),
            state: vec![0x01],
        },
    );
    outbound.send_all(mgr.senders());
    assert!(rx2.try_recv().is_err());

    let outbound = mgr.handle_update(
        "s2",
        "bob",
        TenantId::new(1),
        DatabaseId::DEFAULT,
        &PresenceUpdateMsg {
            channel: "doc:d1".into(),
            state: vec![0x02],
        },
    );
    outbound.send_all(mgr.senders());

    let outbound = mgr.handle_update(
        "s1",
        "alice",
        TenantId::new(1),
        DatabaseId::DEFAULT,
        &PresenceUpdateMsg {
            channel: "doc:d1".into(),
            state: vec![0x01],
        },
    );
    outbound.send_all(mgr.senders());
    let queued = rx2.try_recv().unwrap();
    assert_eq!(&*queued.channel, "doc:d1");
    let frame = SyncFrame::from_bytes(&queued.bytes).unwrap();
    assert_eq!(frame.msg_type, SyncMessageType::PresenceBroadcast);
    let broadcast: PresenceBroadcastMsg = frame.decode_body().unwrap();
    assert_eq!(broadcast.channel, "doc:d1");
    assert_eq!(broadcast.peers.len(), 2);
}

#[test]
fn unregister_broadcasts_leave() {
    let (mut mgr, _rx1, mut rx2) = setup();

    let out = mgr.handle_update(
        "s1",
        "alice",
        TenantId::new(1),
        DatabaseId::DEFAULT,
        &PresenceUpdateMsg {
            channel: "doc:d1".into(),
            state: vec![],
        },
    );
    out.send_all(mgr.senders());
    let out = mgr.handle_update(
        "s2",
        "bob",
        TenantId::new(1),
        DatabaseId::DEFAULT,
        &PresenceUpdateMsg {
            channel: "doc:d1".into(),
            state: vec![],
        },
    );
    out.send_all(mgr.senders());
    while rx2.try_recv().is_ok() {}

    let outbound = mgr.unregister_session("s1");
    outbound.send_all(mgr.senders());

    let queued = rx2.try_recv().unwrap();
    assert_eq!(&*queued.channel, "doc:d1");
    let frame = SyncFrame::from_bytes(&queued.bytes).unwrap();
    assert_eq!(frame.msg_type, SyncMessageType::PresenceLeave);
    let leave: PresenceLeaveMsg = frame.decode_body().unwrap();
    assert_eq!(leave.user_id, "alice");
}

#[test]
fn max_channels_per_session_enforced() {
    let config = PresenceConfig {
        max_channels_per_session: 2,
        ..Default::default()
    };
    let mut mgr = PresenceManager::new(config);
    let (tx, _rx) = mpsc::channel(64);
    mgr.register_session("s1".into(), SessionSender::new(tx));

    for channel in ["ch1", "ch2", "ch3"] {
        mgr.handle_update(
            "s1",
            "alice",
            TenantId::new(1),
            DatabaseId::DEFAULT,
            &PresenceUpdateMsg {
                channel: channel.into(),
                state: vec![],
            },
        );
    }

    assert_eq!(mgr.session_channels.get("s1").unwrap().len(), 2);
}

#[test]
fn sweep_expired_peers() {
    let config = PresenceConfig {
        ttl_ms: 100,
        ..Default::default()
    };
    let mut mgr = PresenceManager::new(config);
    let (tx, _rx) = mpsc::channel(64);
    mgr.register_session("s1".into(), SessionSender::new(tx));

    let channel = mgr
        .channels
        .entry(ChannelKey::new(
            TenantId::new(1),
            DatabaseId::DEFAULT,
            "doc:d1",
        ))
        .or_insert_with(|| ChannelState::new("doc:d1".into()));
    channel.upsert_peer(
        "s1",
        PeerState {
            user_id: "alice".into(),
            session_id: "s1".into(),
            state: vec![],
            last_seen: Instant::now() - std::time::Duration::from_secs(1),
        },
    );
    mgr.session_channels
        .entry("s1".into())
        .or_default()
        .insert(ChannelKey::new(
            TenantId::new(1),
            DatabaseId::DEFAULT,
            "doc:d1",
        ));

    assert_eq!(mgr.total_peers(), 1);
    let outbound = mgr.sweep_expired();
    outbound.send_all(mgr.senders());
    assert_eq!(mgr.total_peers(), 0);
    assert_eq!(mgr.channel_count(), 0);
}

#[test]
fn subscribe_to_channel_auto_join() {
    let config = PresenceConfig::default();
    let mut mgr = PresenceManager::new(config);
    let (tx, _rx) = mpsc::channel(64);
    mgr.register_session("s1".into(), SessionSender::new(tx));

    let channel_key = ChannelKey::new(TenantId::new(1), DatabaseId::DEFAULT, "doc:d1");
    mgr.subscribe_to_channel("s1", TenantId::new(1), DatabaseId::DEFAULT, "doc:d1");
    assert!(mgr.channels.contains_key(&channel_key));
    assert!(
        mgr.session_channels
            .get("s1")
            .unwrap()
            .contains(&channel_key)
    );
}

#[test]
fn empty_after_all_disconnect() {
    let (mut mgr, _, _) = setup();
    let out = mgr.handle_update(
        "s1",
        "alice",
        TenantId::new(1),
        DatabaseId::DEFAULT,
        &PresenceUpdateMsg {
            channel: "ch1".into(),
            state: vec![],
        },
    );
    out.send_all(mgr.senders());
    let out = mgr.handle_update(
        "s2",
        "bob",
        TenantId::new(1),
        DatabaseId::DEFAULT,
        &PresenceUpdateMsg {
            channel: "ch1".into(),
            state: vec![],
        },
    );
    out.send_all(mgr.senders());

    mgr.unregister_session("s1");
    mgr.unregister_session("s2");

    assert_eq!(mgr.channel_count(), 0);
    assert_eq!(mgr.total_peers(), 0);
}

#[test]
fn same_channel_is_isolated_between_tenants() {
    let (mut mgr, mut rx1, mut rx2) = setup();
    let update = || PresenceUpdateMsg {
        channel: "doc:shared".into(),
        state: vec![],
    };

    let outbound = mgr.handle_update(
        "s1",
        "alice",
        TenantId::new(1),
        DatabaseId::DEFAULT,
        &update(),
    );
    outbound.send_all(mgr.senders());
    let outbound = mgr.handle_update(
        "s2",
        "bob",
        TenantId::new(2),
        DatabaseId::DEFAULT,
        &update(),
    );
    outbound.send_all(mgr.senders());

    assert!(rx1.try_recv().is_err());
    assert!(rx2.try_recv().is_err());
    assert_eq!(mgr.channel_count(), 2);
    assert_eq!(mgr.total_peers(), 2);
}

#[test]
fn same_channel_is_isolated_between_databases() {
    let (mut mgr, mut rx1, mut rx2) = setup();
    let update = |channel: &str| PresenceUpdateMsg {
        channel: channel.into(),
        state: vec![],
    };

    let outbound = mgr.handle_update(
        "s1",
        "alice",
        TenantId::new(1),
        DatabaseId::new(7),
        &update("doc:shared"),
    );
    outbound.send_all(mgr.senders());
    let outbound = mgr.handle_update(
        "s2",
        "bob",
        TenantId::new(1),
        DatabaseId::new(8),
        &update("doc:shared"),
    );
    outbound.send_all(mgr.senders());

    assert!(rx1.try_recv().is_err());
    assert!(rx2.try_recv().is_err());
    assert_eq!(mgr.channel_count(), 2);
    assert_eq!(mgr.total_peers(), 2);
}
