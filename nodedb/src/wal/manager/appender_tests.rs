use super::*;

/// A clock before the epoch draws low ordinals, whose millisecond is `0`.
/// A reader takes epoch 0 for a real time, so the stamp is refused.
#[test]
fn an_ordinal_with_no_real_millisecond_is_refused() {
    assert_eq!(stamp_ms_of_ordinal(5_000_000).expect("a real time"), 5);
    assert!(stamp_ms_of_ordinal(1).is_err());
    assert!(stamp_ms_of_ordinal(-1).is_err());
}

#[test]
fn each_record_carries_the_key_of_the_appender_that_wrote_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    let (t, v, db) = (TenantId::new(1), VShardId::new(0), DatabaseId::DEFAULT);

    let keyed = wal
        .appender(0xAB)
        .with_event_source(crate::event::EventSource::User);
    keyed.append_put(t, v, db, b"keyed").expect("keyed append");
    wal.appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_put(t, v, db, b"unkeyed")
        .expect("unkeyed append");
    keyed
        .append_put(t, v, db, b"keyed again")
        .expect("keyed append");
    wal.sync().expect("sync");

    let keys: Vec<u64> = wal
        .replay()
        .expect("replay")
        .iter()
        .map(|record| record.apply_key())
        .collect();
    assert_eq!(keys, vec![0xAB, NO_APPLY_KEY, 0xAB]);
}

#[tokio::test]
async fn a_record_carries_its_write_hlc_or_its_metadata_entry_stamp_or_zero() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    let (t, v, db) = (TenantId::new(1), VShardId::new(0), DatabaseId::DEFAULT);
    let appender = || {
        wal.appender(NO_APPLY_KEY)
            .with_event_source(crate::event::EventSource::User)
    };
    appender()
        .with_commit_hlc(77)
        .append_put(t, v, db, b"stamped")
        .expect("append");
    super::super::effect_stamp::with_effect_stamp(Some(55), async {
        appender().append_put(t, v, db, b"effect").expect("append");
        appender()
            .with_commit_hlc(66)
            .append_put(t, v, db, b"own stamp wins")
            .expect("append");
    })
    .await;
    appender()
        .append_put(t, v, db, b"unstamped")
        .expect("append");
    wal.sync().expect("sync");

    let hlcs: Vec<u64> = wal
        .replay()
        .expect("replay")
        .iter()
        .map(|record| record.header.commit_hlc)
        .collect();
    assert_eq!(hlcs, [77, 55, 66, 0]);
}

#[test]
fn a_recording_appender_collects_every_lsn_it_writes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    let (t, v, db) = (TenantId::new(1), VShardId::new(0), DatabaseId::DEFAULT);
    let sink = Mutex::new(Vec::new());

    let recording = wal
        .recording_appender(NO_APPLY_KEY, &sink)
        .with_event_source(crate::event::EventSource::User);
    let first = recording.append_put(t, v, db, b"a").expect("append");
    wal.appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_put(t, v, db, b"unrecorded")
        .expect("append");
    let second = recording.append_put(t, v, db, b"b").expect("append");

    let recorded: Vec<Lsn> = sink
        .lock()
        .expect("sink")
        .iter()
        .map(|record| record.lsn)
        .collect();
    assert_eq!(recorded, vec![first, second]);
}
