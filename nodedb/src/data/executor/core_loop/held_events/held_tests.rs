use std::sync::Arc;

use super::*;
use crate::event::types::RowId;
use crate::event::{EventSource, WriteOp};
use crate::types::{DatabaseId, Lsn, TenantId, VShardId};

fn event(index: u32) -> WriteEvent {
    WriteEvent {
        sequence: 0,
        collection: Arc::from("orders"),
        op: WriteOp::Insert,
        row_id: RowId::Batch,
        lsn: Lsn::new(u64::from(index)),
        record: None,
        database_id: DatabaseId::DEFAULT,
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        source: EventSource::User,
        new_value: Some(Arc::from(index.to_le_bytes().as_slice())),
        old_value: None,
        system_time_ms: None,
        valid_time_ms: None,
        valid_interval: None,
        user_id: None,
        statement_digest: None,
        commit_hlc: None,
        image_fault: None,
        crdt_bytes: Vec::new(),
    }
}

fn at(threshold: usize) -> HeldSpillAt {
    HeldSpillAt {
        core_id: 0,
        number: 7,
        threshold,
    }
}

fn spill_dir(data_dir: &Path) -> std::path::PathBuf {
    SpillKind::Txn.core_dir(data_dir, 0).join("held-events-7")
}

fn drained(held: &mut HeldEvents) -> Vec<u64> {
    let mut lsns = Vec::new();
    held.drain(|event| lsns.push(event.lsn.as_u64()))
        .expect("drain");
    lsns
}

#[test]
fn a_held_set_that_never_spills_touches_no_file() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let mut held = HeldEvents::new(at(usize::MAX), None);
    for index in 0..100 {
        held.push(event(index), data_dir.path()).expect("hold");
    }
    assert!(held.space.is_none(), "no spill space was built");
    assert!(!spill_dir(data_dir.path()).exists());
    assert_eq!(drained(&mut held), (0..100).collect::<Vec<u64>>());
    drop(held);
    assert!(!spill_dir(data_dir.path()).exists());
}

#[test]
fn spilled_and_held_events_drain_in_hold_order() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    // Every second push spills the tail, so the last event stays in RAM.
    let threshold = super::super::spooled_event::held_event_weight(&event(0));
    let tracker = std::sync::Arc::new(
        crate::data::executor::handlers::spill::SpillQuotaTracker::new(1, None),
    );
    let tenant = TenantId::new(1);
    let lease = tracker.lease(tenant, false);
    let mut held = HeldEvents::new(at(threshold), Some(lease));
    for index in 0..21 {
        held.push(event(index), data_dir.path()).expect("hold");
    }
    assert_eq!(held.spilled_len(), 20);
    assert!(
        tracker.active_bytes(tenant) > 1,
        "enforce=false must account above tight cap"
    );
    assert!(held.spool.tail_bytes() > 0, "one event stays in RAM");
    assert!(spill_dir(data_dir.path()).is_dir());
    assert_eq!(drained(&mut held), (0..21).collect::<Vec<u64>>());
    assert_eq!(
        tracker.active_bytes(tenant),
        0,
        "drain must release all held spill bytes"
    );
    drop(held);
    assert!(
        !spill_dir(data_dir.path()).exists(),
        "the spilled set removes its directory"
    );
}

#[test]
fn a_failed_spill_drops_every_event_after_one_error() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let dir = spill_dir(data_dir.path());
    // A file where the spill directory goes: the spill cannot create it.
    std::fs::create_dir_all(dir.parent().expect("parent")).expect("mkdir");
    std::fs::write(&dir, b"in the way").expect("block the directory");
    let mut held = HeldEvents::new(at(0), None);
    assert!(
        held.push(event(0), data_dir.path()).is_err(),
        "the spill fails"
    );
    assert!(held.failure().is_some());
    for index in 1..50 {
        held.push(event(index), data_dir.path())
            .expect("a failed set drops the event");
    }
    assert_eq!(held.spool.tail_bytes(), 0, "a failed set holds nothing");
    assert!(drained(&mut held).is_empty());
}

#[test]
fn a_spill_file_that_does_not_read_back_stops_the_drain() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let mut held = HeldEvents::new(at(0), None);
    for index in 0..5 {
        held.push(event(index), data_dir.path()).expect("hold");
    }
    for file in std::fs::read_dir(spill_dir(data_dir.path())).expect("spill dir") {
        let path = file.expect("entry").path();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .and_then(|file| file.set_len(2))
            .expect("cut the spill file");
    }
    let mut sent = 0;
    assert!(held.drain(|_| sent += 1).is_err());
    assert_eq!(sent, 0);
}
