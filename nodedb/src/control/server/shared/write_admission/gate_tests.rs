use std::collections::BTreeMap;

use super::*;
use crate::control::cluster::calvin::scheduler::lock_manager::{AcquireOutcome, LockMode};

fn coll() -> LockKey {
    LockKey::Collection {
        collection: Arc::from("c"),
    }
}

fn row(surrogate: u32) -> LockKey {
    LockKey::Surrogate {
        collection: Arc::from("c"),
        surrogate,
    }
}

fn row_write(surrogate: u32) -> BTreeMap<LockKey, LockMode> {
    BTreeMap::from([
        (row(surrogate), LockMode::Exclusive),
        (coll(), LockMode::Intent),
    ])
}

fn request(keys: BTreeMap<LockKey, LockMode>, sequenced: bool) -> AdmissionKeys {
    AdmissionKeys { keys, sequenced }
}

fn autocommit(position: u32) -> TxnId {
    TxnId::new(TxnId::AUTOCOMMIT_EPOCH, position)
}

/// Two row writes of distinct rows hold the collection `Intent` together.
/// The guard passes each key in its own mode.
#[test]
fn row_writes_of_distinct_rows_admit_together() {
    let lock_manager = Arc::new(Mutex::new(LockManager::new()));
    let first = probe(
        Arc::clone(&lock_manager),
        autocommit(0),
        request(row_write(1), true),
        None,
    );
    let second = probe(
        Arc::clone(&lock_manager),
        autocommit(1),
        request(row_write(2), true),
        None,
    );
    assert!(matches!(first, WriteAdmission::FastPath { guard: Some(_) }));
    assert!(matches!(
        second,
        WriteAdmission::FastPath { guard: Some(_) }
    ));
    drop((first, second));
    assert_eq!(lock_manager.lock().expect("table").lock_count(), 0);
}

/// A Calvin truncate holds the collection `Exclusive`. A sequenced row
/// write routes to the scheduler, and an unsequenced one waits.
#[test]
fn a_contended_write_routes_when_sequenced_and_waits_otherwise() {
    let lock_manager = Arc::new(Mutex::new(LockManager::new()));
    let truncate = TxnId::new(3, 0);
    assert_eq!(
        lock_manager
            .lock()
            .expect("table")
            .acquire(truncate, BTreeMap::from([(coll(), LockMode::Exclusive)]))
            .outcome,
        AcquireOutcome::Ready
    );
    let routed = probe(
        Arc::clone(&lock_manager),
        autocommit(0),
        request(row_write(1), true),
        None,
    );
    assert!(matches!(routed, WriteAdmission::RouteToCalvin));
    let waits = probe(
        Arc::clone(&lock_manager),
        autocommit(1),
        request(row_write(1), false),
        None,
    );
    assert!(matches!(waits, WriteAdmission::Wait(_)));
    assert_eq!(
        lock_manager.lock().expect("table").holder_count(),
        1,
        "a refused probe takes no key"
    );
}

/// A Calvin transaction that needs a key a fast-path write holds waits
/// for the guard's drop, which promotes it.
#[test]
fn a_calvin_writer_waits_for_the_fast_path_guard() {
    let lock_manager = Arc::new(Mutex::new(LockManager::new()));
    let admitted = probe(
        Arc::clone(&lock_manager),
        autocommit(0),
        request(row_write(1), true),
        None,
    );
    assert!(matches!(
        admitted,
        WriteAdmission::FastPath { guard: Some(_) }
    ));
    let truncate = TxnId::new(3, 0);
    assert_eq!(
        lock_manager
            .lock()
            .expect("table")
            .acquire(truncate, BTreeMap::from([(coll(), LockMode::Exclusive)]))
            .outcome,
        AcquireOutcome::Blocked
    );
    drop(admitted);
    assert!(
        lock_manager
            .lock()
            .expect("table")
            .is_ready(truncate, &BTreeMap::from([(coll(), LockMode::Exclusive)]))
    );
}

/// A write that names no lock key takes the fast path with no guard.
#[test]
fn a_write_with_no_keys_takes_no_guard() {
    let lock_manager = Arc::new(Mutex::new(LockManager::new()));
    let admission = probe(lock_manager, autocommit(0), AdmissionKeys::default(), None);
    assert!(matches!(
        admission,
        WriteAdmission::FastPath { guard: None }
    ));
}

/// A guarded write still between its admit and its landing when its
/// scheduler retires holds the next scheduler's fence. Once it lands,
/// the fence waits for its index. Its keys on the retired table order
/// nothing on the new one.
#[test]
fn a_guarded_write_in_flight_at_retirement_fences_the_next_scheduler() {
    use super::super::tickets::{AdmissionTickets, FenceState};

    const VSHARD: u32 = 7;
    const GROUP: u64 = 4;
    let tickets = Arc::new(AdmissionTickets::new());
    let retired_table = Arc::new(Mutex::new(LockManager::new()));
    let ticket = tickets.open(VSHARD);
    let admission = probe(
        Arc::clone(&retired_table),
        autocommit(0),
        request(row_write(1), true),
        None,
    )
    .carrying(ticket);
    let WriteAdmission::FastPath {
        guard: Some(mut guard),
    } = admission
    else {
        panic!("an uncontended row write holds its keys");
    };

    // The scheduler retires, and a new one starts on a new table.
    let fence = tickets.start_fence(VSHARD);
    assert_eq!(
        tickets.fence_state(fence, GROUP),
        FenceState::Open,
        "the in-flight write holds the fence"
    );

    guard.landed(GROUP, 15);
    assert_eq!(
        tickets.fence_state(fence, GROUP),
        FenceState::Through(Some(15)),
        "the landed write fences until its index applies"
    );
    drop(guard);
    assert_eq!(
        tickets.fence_state(fence, GROUP),
        FenceState::Through(Some(15)),
        "dropping the keys keeps the landing"
    );
}

/// A wait carries its ticket on into the guard it acquires.
#[tokio::test]
async fn a_wait_carries_its_ticket_into_its_guard() {
    use super::super::tickets::{AdmissionTickets, FenceState};

    let tickets = Arc::new(AdmissionTickets::new());
    let table = Arc::new(Mutex::new(LockManager::new()));
    let holder = TxnId::new(9, 0);
    assert_eq!(
        table
            .lock()
            .expect("table")
            .acquire(holder, BTreeMap::from([(coll(), LockMode::Exclusive)]))
            .outcome,
        AcquireOutcome::Ready
    );
    let admission = probe(
        Arc::clone(&table),
        autocommit(0),
        request(row_write(1), false),
        None,
    )
    .carrying(tickets.open(7));
    let WriteAdmission::Wait(wait) = admission else {
        panic!("a contended write that cannot route waits");
    };
    let _ = table.lock().expect("table").release(holder);
    let guard = wait
        .acquire(tokio::time::Instant::now() + std::time::Duration::from_secs(10))
        .await
        .expect("the keys free up");
    let fence = tickets.start_fence(7);
    assert_eq!(tickets.fence_state(fence, 4), FenceState::Open);
    drop(guard);
    assert_eq!(tickets.fence_state(fence, 4), FenceState::Through(None));
}
